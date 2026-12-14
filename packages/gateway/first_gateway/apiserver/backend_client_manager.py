import asyncio
import hashlib
import ipaddress
import logging
import os
import socket
import threading
import time
import urllib.request
import uuid
import weakref
from collections import OrderedDict
from collections.abc import Coroutine
from dataclasses import dataclass
from ssl import SSLContext
from typing import Any, TypedDict

import aiohttp
import aiohttp_socks
from yarl import URL

from first_common.schema.types import SecretRef

from ..database.redis.router_config import BackendConfig, DeploymentConfig, RouterConfig
from ..services.pilot_control import pilot_ssl_context
from ..settings import Settings

logger = logging.getLogger(__name__)

_background_tasks: set[asyncio.Task[None]] = set()


def _on_done(task: asyncio.Task[None]) -> None:
    _background_tasks.discard(task)
    if task.cancelled():
        return
    if exc := task.exception():
        logger.error("Background task failed", exc_info=exc)


def _run_background(coro: Coroutine[None, None, None]) -> None:
    task = asyncio.create_task(coro)
    _background_tasks.add(task)
    task.add_done_callback(_on_done)


def _in_no_proxy_network(host: str) -> bool:
    """True if `host` is an IP address inside a CIDR entry of NO_PROXY.

    urllib's NO_PROXY matching is suffix-only, so it cannot exempt a subnet of
    compute nodes addressed by IP (e.g. ``10.124.0.0/16``).
    """
    try:
        addr = ipaddress.ip_address(host)
    except ValueError:
        return False
    no_proxy = os.environ.get("NO_PROXY") or os.environ.get("no_proxy") or ""
    for entry in no_proxy.split(","):
        if "/" not in entry:
            continue
        try:
            if addr in ipaddress.ip_network(entry.strip(), strict=False):
                return True
        except ValueError:
            continue
    return False


def _egress_proxy(url: str) -> str | None:
    """The env-configured egress proxy for `url`, or None if NO_PROXY exempts it.

    The backend connector is given its proxy explicitly, so NO_PROXY is applied
    here.  It may also list CIDR networks, matched against IP-address hosts.
    """
    proxy = os.environ.get("ALL_PROXY") or os.environ.get("HTTPS_PROXY")
    if not proxy:
        return None
    host = URL(url).host or ""
    if urllib.request.proxy_bypass(host) or _in_no_proxy_network(host):
        return None
    return proxy


# To accomodate different OS platform (MacOS/Linux)
TCP_KEEPIDLE_OR_KEEPALIVE: int = getattr(socket, "TCP_KEEPALIVE", None) or getattr(
    socket, "TCP_KEEPIDLE"
)

# aiohttp has no write timeout: its read timer starts once the request body is
# written.  On Linux, TCP_USER_TIMEOUT bounds how long sent data may stay
# unacknowledged, so a peer that stops reading a large prompt fails the request
# after this long instead of after the kernel's retransmission limit (~15 min).
# A live peer acknowledges promptly, including keepalive probes during a silent
# prefill, so it never trips.  (macOS has no equivalent; tests run there.)
WRITE_STALL_TIMEOUT_MS = 60_000

SOCKET_OPTS = [
    (socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1),
    (socket.IPPROTO_TCP, TCP_KEEPIDLE_OR_KEEPALIVE, 60),
    (socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 15),
    (socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 4),
]
if hasattr(socket, "TCP_USER_TIMEOUT"):
    SOCKET_OPTS.append(
        (socket.IPPROTO_TCP, socket.TCP_USER_TIMEOUT, WRITE_STALL_TIMEOUT_MS)
    )


def _keepalive_socket(addr_info: Any) -> socket.socket:
    """Socket factory for direct backend connections: TCP keepalive on, and a
    bound on unacknowledged writes where the OS supports it."""
    family, type_, proto, _, _ = addr_info
    sock = socket.socket(family=family, type=type_, proto=proto)
    for level, option, value in SOCKET_OPTS:
        sock.setsockopt(level, option, value)
    return sock


# `sock_read` is a per-read inactivity limit, not an end-to-end deadline: long
# prefills can be silent before the first SSE chunk, and a unary completion
# sends nothing until it is done.  `connect` also covers the wait for a free
# connection and the TLS handshake.
BACKEND_TIMEOUT = aiohttp.ClientTimeout(
    total=None, connect=10.0, sock_connect=5.0, sock_read=900.0
)

KEEPALIVE_EXPIRY = 30.0

# Retain a bounded receipt history for operations. Active drains are never
# evicted; an evicted historical activation simply fails a later exact lookup.
DRAIN_RECEIPT_HISTORY = 64


class DrainReceiptSnapshot(TypedDict):
    id: str
    backend_id: str
    source_url_sha256: str
    activation_version: int
    catalog_version: int
    state: str
    in_flight: int
    started_at: float
    elapsed_seconds: float
    timeout_seconds: int


class DrainSnapshot(TypedDict):
    schema_version: int
    worker_id: str
    drain_receipt_history: int
    drains: list[DrainReceiptSnapshot]


# Extra attempts when no connection to the backend could be established (the
# request was never sent, so repeating it is safe), and the pause before each.
CONNECT_RETRIES = 2
CONNECT_RETRY_DELAY_SEC = 0.5

# A retired client stays open until its in-flight requests finish, up to this
# limit, after which the remaining ones are cut off.
DRAIN_TIMEOUT_SEC = 20 * 60
DRAIN_POLL_SEC = 5.0

# What a backend call can raise: connection, protocol and timeout failures,
# including those of the egress proxy.  HTTP error statuses are not raised.
BACKEND_ERRORS: tuple[type[Exception], ...] = (
    aiohttp.ClientError,
    asyncio.TimeoutError,
    OSError,
    aiohttp_socks.ProxyError,
    aiohttp_socks.ProxyConnectionError,
    aiohttp_socks.ProxyTimeoutError,
)

_CONNECT_ERRORS: tuple[type[Exception], ...] = (
    aiohttp.ClientConnectorError,
    aiohttp.ConnectionTimeoutError,
    aiohttp_socks.ProxyError,
    aiohttp_socks.ProxyConnectionError,
    aiohttp_socks.ProxyTimeoutError,
)


def is_read_timeout(exc: BaseException) -> bool:
    """True if the backend accepted the request and then went silent."""
    return isinstance(exc, aiohttp.SocketTimeoutError)


def _connector(
    limit: int, ssl: SSLContext | bool, proxy: str | None
) -> aiohttp.TCPConnector:
    if proxy is None:
        return aiohttp.TCPConnector(
            limit=limit,
            limit_per_host=0,
            keepalive_timeout=KEEPALIVE_EXPIRY,
            ssl=ssl,
            socket_factory=_keepalive_socket,
        )
    # python-socks has no "socks5h" scheme: it is socks5 with the name resolved
    # by the proxy.
    remote_dns = proxy.startswith("socks5h://")
    return aiohttp_socks.ProxyConnector.from_url(
        proxy.replace("socks5h://", "socks5://", 1),
        rdns=True if remote_dns else None,
        limit=limit,
        limit_per_host=0,
        keepalive_timeout=KEEPALIVE_EXPIRY,
        ssl=ssl,
    )


class BackendClient:
    """HTTP client for one backend: a connection pool and its fixed headers.

    Uses aiohttp, whose pool takes and returns a connection in constant time
    and reads the response with little per-chunk overhead.  (httpx/httpcore
    rescanned every connection on each acquire and release, which dominated
    gateway CPU at a few hundred requests in flight.)
    """

    def __init__(
        self,
        base_url: str,
        *,
        headers: dict[str, str] | None = None,
        max_connections: int = 100,
        ssl: SSLContext | bool = True,
        proxy: str | None = None,
        timeout: aiohttp.ClientTimeout = BACKEND_TIMEOUT,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self._session = aiohttp.ClientSession(
            connector=_connector(max_connections, ssl, proxy),
            headers={"Accept-Encoding": "identity", **(headers or {})},
            timeout=timeout,
        )
        self._posting = 0  # waiting for response headers
        # Weak, so finished responses drop out by themselves.
        self._responses: weakref.WeakSet[aiohttp.ClientResponse] = weakref.WeakSet()

    @property
    def in_flight(self) -> int:
        """Requests whose response has not been fully received or closed."""
        return self._posting + sum(not r.closed for r in self._responses)

    @property
    def is_closed(self) -> bool:
        return self._session.closed

    async def post(
        self, path: str, body: bytes, *, headers: dict[str, str] | None = None
    ) -> aiohttp.ClientResponse:
        """POST a JSON body to ``base_url + path``; returns at the response
        headers.  The caller reads the body and then releases or closes the
        response.  Raises one of BACKEND_ERRORS.
        """
        url = self.base_url + path
        request_headers = {"Content-Type": "application/json", **(headers or {})}
        self._posting += 1
        try:
            for attempt in range(CONNECT_RETRIES + 1):
                try:
                    response = await self._session.post(
                        url, data=body, headers=request_headers
                    )
                    self._responses.add(response)
                    return response
                except _CONNECT_ERRORS:
                    if attempt == CONNECT_RETRIES:
                        raise
                    await asyncio.sleep(CONNECT_RETRY_DELAY_SEC * attempt)
            raise AssertionError("unreachable")
        finally:
            self._posting -= 1

    async def aclose(self) -> None:
        await self._session.close()


class BackendClientManager:
    """Maintains one BackendClient per healthy deployment backend.

    Clients are created on the first RouterConfig swap that introduces a
    backend. When a backend changes or disappears from the config, its client is
    retired: it gets no new requests, and closes once its in-flight requests
    finish (see DRAIN_TIMEOUT_SEC). Reusing clients across requests amortizes
    mTLS handshake and connection-pool costs.
    """

    def __init__(self, settings: Settings) -> None:
        self._clients: dict[str, BackendClient] = {}
        self._configs: dict[str, tuple[BackendConfig, DeploymentConfig]] = {}
        self._settings = settings
        self.worker_id = str(uuid.uuid4())
        self._drains: OrderedDict[str, _DrainReceipt] = OrderedDict()
        self._drain_lock = threading.Lock()

    def get(self, backend_id: str) -> BackendClient | None:
        return self._clients.get(backend_id)

    async def on_config_swap(self, cfg: RouterConfig) -> None:
        incoming: dict[str, tuple[BackendConfig, DeploymentConfig]] = {
            backend.id: (backend, deployment)
            for model in cfg.models
            for deployment in model.deployments
            for backend in deployment.backends
        }

        # Backends that should be added or updated. One bad backend (e.g. an
        # unresolvable api_key) must not block the others; a failed update
        # keeps serving with the previous client.
        failed: list[str] = []
        client: BackendClient | None

        for backend_id, (backend, deployment) in incoming.items():
            recreate = self._should_recreate(backend_id, backend, deployment)
            if backend_id in self._clients and not recreate:
                continue
            try:
                client = self._create_client(backend, deployment)
            except Exception:
                logger.exception(f"Failed to create client for backend {backend_id}")
                failed.append(backend_id)
                continue
            if recreate:
                old = self._clients[backend_id]
                receipt = self._track_drain(
                    backend_id, old, cfg.version, cfg.catalog_version
                )
                logger.info(
                    f"Swapped client for backend {backend_id}: "
                    f"{old.base_url} -> {client.base_url}; "
                    f"draining {old.in_flight} in-flight request(s) from the old client"
                )
                _run_background(self._drain_client(receipt, old))
            self._clients[backend_id] = client
            self._configs[backend_id] = (backend, deployment)

        # Backends that should be removed
        for backend_id in set(self._clients) - incoming.keys():
            client = self._clients.pop(backend_id)
            self._configs.pop(backend_id, None)
            receipt = self._track_drain(
                backend_id, client, cfg.version, cfg.catalog_version
            )
            logger.info(
                f"Removed backend {backend_id}; draining {client.in_flight} "
                f"in-flight request(s) from {client.base_url}"
            )
            _run_background(self._drain_client(receipt, client))

        if failed:
            raise RuntimeError(f"Failed to create clients for backends: {failed}")

    def _should_recreate(
        self, backend_id: str, backend: BackendConfig, deployment: DeploymentConfig
    ) -> bool:
        """Return True if backend in self._clients and in need of update."""
        if backend_id in self._clients:
            current_backend, current_deployment = self._configs[backend_id]
            if (
                current_backend.api_key != backend.api_key
                or current_backend.mtls != backend.mtls
                or current_backend.model_url != backend.model_url
                or current_deployment.kind != deployment.kind
                or current_deployment.cluster_name != deployment.cluster_name
                or current_deployment.router_params.max_backend_concurrency
                != deployment.router_params.max_backend_concurrency
            ):
                return True
        return False

    def _track_drain(
        self,
        backend_id: str,
        client: BackendClient,
        activation_version: int,
        catalog_version: int = 0,
    ) -> "_DrainReceipt":
        source_digest = hashlib.sha256(client.base_url.encode("utf-8")).hexdigest()
        key = f"{backend_id}:{activation_version}:{source_digest}"
        receipt = _DrainReceipt(
            key=key,
            backend_id=backend_id,
            source_url_sha256=source_digest,
            activation_version=activation_version,
            catalog_version=catalog_version,
            started_at=time.time(),
            in_flight=client.in_flight,
        )
        with self._drain_lock:
            if key in self._drains:
                raise RuntimeError(f"Duplicate backend drain activation: {key}")
            self._drains[key] = receipt
            self._prune_drains_locked()
        return receipt

    def _prune_drains_locked(self) -> None:
        completed = [k for k, v in self._drains.items() if v.state != "draining"]
        for old_key in completed[: max(0, len(completed) - DRAIN_RECEIPT_HISTORY)]:
            del self._drains[old_key]

    def drain_snapshot(self) -> DrainSnapshot:
        """A privacy-safe, consistent receipt snapshot for the private metrics port.

        ``in_flight`` is sampled only on the API worker's event loop. The WSGI
        metrics thread never iterates aiohttp's weak response set. A completed
        receipt is published atomically with zero in-flight requests; timeout or
        shutdown can never be mistaken for successful settlement.
        """
        now = time.time()
        with self._drain_lock:
            drains: list[DrainReceiptSnapshot] = [
                {
                    "id": receipt.key,
                    "backend_id": receipt.backend_id,
                    "source_url_sha256": receipt.source_url_sha256,
                    "activation_version": receipt.activation_version,
                    "catalog_version": receipt.catalog_version,
                    "state": receipt.state,
                    "in_flight": receipt.in_flight,
                    "started_at": receipt.started_at,
                    "elapsed_seconds": max(0.0, now - receipt.started_at),
                    "timeout_seconds": DRAIN_TIMEOUT_SEC,
                }
                for receipt in self._drains.values()
            ]
        return {
            "schema_version": 1,
            "worker_id": self.worker_id,
            "drain_receipt_history": DRAIN_RECEIPT_HISTORY,
            "drains": drains,
        }

    async def _drain_client(
        self, receipt: "_DrainReceipt", client: BackendClient
    ) -> None:
        """Close a retired client once its in-flight requests finish.

        No request can be missed: the inference route starts its `post` without
        awaiting anything after it looks up the client.
        """
        start = time.monotonic()
        try:
            while True:
                remaining = client.in_flight
                with self._drain_lock:
                    receipt.in_flight = remaining
                if not remaining or time.monotonic() - start >= DRAIN_TIMEOUT_SEC:
                    break
                await asyncio.sleep(DRAIN_POLL_SEC)
            elapsed = time.monotonic() - start
            with self._drain_lock:
                receipt.in_flight = remaining
                receipt.state = "timed_out" if remaining else "complete"
                self._prune_drains_locked()
            if remaining:
                logger.warning(
                    f"Drain timed out for backend {receipt.backend_id}: closing "
                    f"{client.base_url} with {remaining} request(s) still in "
                    f"flight after {elapsed:.0f}s"
                )
            else:
                logger.info(
                    f"Drain complete for backend {receipt.backend_id}: {client.base_url} "
                    f"has no requests in flight after {elapsed:.0f}s"
                )
        finally:  # also when cancelled at shutdown
            with self._drain_lock:
                if receipt.state == "draining":
                    receipt.state = "closed"
            await client.aclose()

    async def close_all(self) -> None:
        for client in self._clients.values():
            await client.aclose()
        self._clients.clear()
        self._configs.clear()

    def _create_client(
        self, backend: BackendConfig, deployment: DeploymentConfig
    ) -> BackendClient:
        headers: dict[str, str] = {}
        if backend.api_key:
            resolved = SecretRef(backend.api_key).resolve().get_secret_value()
            headers["Authorization"] = f"Bearer {resolved}"

        verify: SSLContext | bool = True
        if deployment.kind == "pilot":
            verify = pilot_ssl_context(self._settings, deployment.cluster_name)
        elif backend.mtls:
            verify = backend.mtls.ssl_context()

        return BackendClient(
            backend.model_url,
            headers=headers,
            max_connections=deployment.router_params.max_backend_concurrency,
            ssl=verify,
            proxy=_egress_proxy(backend.model_url),
        )

    @property
    def clients(self) -> dict[str, BackendClient]:
        return self._clients


@dataclass
class _DrainReceipt:
    key: str
    backend_id: str
    source_url_sha256: str
    activation_version: int
    catalog_version: int
    started_at: float
    in_flight: int
    state: str = "draining"
