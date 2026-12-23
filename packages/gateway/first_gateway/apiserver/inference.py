import json
import logging
import time
import uuid
from collections.abc import AsyncGenerator
from typing import Annotated, Any, Awaitable, Callable, NoReturn, cast

import anyio
from fastapi import Depends, Request
from fastapi.responses import Response, StreamingResponse
from starlette.datastructures import Headers
from starlette.types import Receive, Scope, Send

from first_common.errors import (
    BadGateway,
    FirstError,
    GatewayTimeout,
    NotFound,
    ServiceUnavailable,
    UnsupportedEndpoint,
)
from first_common.schema.endpoints.base import (
    SESSION_HEADER,
    SESSION_HEADERS,
    UPSTREAM_USER_ID_HEADER,
    BasePayload,
)
from first_common.schema.endpoints.token_estimation import TokenEstimate
from first_common.schema.structured_logs import InferenceLog, InferenceOutcome
from first_common.schema.types import upstream_endpoint_path

from ..database.redis.admission import AdmissionController, StickyOutcome
from ..database.redis.router_config import (
    BackendConfig,
    DeploymentConfig,
    ModelConfig,
)
from ..services.orchestration import (
    admit_request,
    get_deployment_from_backend_id,
    get_shuffled_backends,
    maintenance_notices,
    maintenance_suffix,
    model_retired_error,
    replacement_alternatives,
)
from ..services.usage import USAGE_PARSERS, TokenUsage, usage_events
from .auth import enforce_permission
from .backend_client_manager import (
    BACKEND_ERRORS,
    BackendClient,
    BackendClientManager,
    close_stream,
    is_read_timeout,
)
from .context import get_request_id, get_request_summary, upstream_timer
from .dependencies import AuthUser
from .metrics import INFERENCE_ATTEMPTS
from .router_config_manager import RouterConfigManager

logger = logging.getLogger(__name__)

# What a 5xx from an inference route means (and who should look at it):
#
#   503 Service Unavailable  No backend was tried: admission refused the request
#                            (cold start, saturated, every backend cooling down,
#                            maintenance). Expected under load; carries
#                            Retry-After. Not an incident by itself.
#   502 Bad Gateway          A backend was tried and failed: it returned a 5xx,
#                            dropped the connection, or sent an invalid body.
#                            The upstream is unhealthy, not the gateway.
#   504 Gateway Timeout      A backend was tried and timed out.
#   500 Internal Error       The gateway itself failed (a bug): look for the
#                            traceback in the gateway logs.
#
# A backend's own 4xx is passed through to the caller unchanged. The InferenceLog
# outcome of each attempt matches: admission_rejected (503), upstream_error
# (502/504), gateway_error (500).  The health alerter alerts on 500s and on a
# deployment's upstream_error rate, never on 503s.

MAX_ATTEMPTS = 3
DEPLOYMENT_HEADER = "X-First-Deployment"
_RETRYABLE_STATUS = (502, 503, 504)
# A stream at least this long that yields no usage is logged as an error. It
# was charged nothing (or kept its estimate, if broken), and finding no usage
# took a full scan of the stream with the event loop blocked: ~0.4 ms per MB.
NO_USAGE_LOG_BYTES = 1 << 20  # ~5k chat tokens

UpstreamHandler = Callable[
    [BackendClient, BasePayload, str, ModelConfig, DeploymentConfig, BackendConfig],
    Awaitable[Response],
]


def _encode_json(payload: dict[str, Any]) -> bytes:
    return json.dumps(
        payload, ensure_ascii=False, separators=(",", ":"), allow_nan=False
    ).encode()


class _UpstreamFailure(Exception):
    """
    A single upstream attempt failed.

    `summary` is a short, user-safe description (e.g. "HTTP 503") suitable for
    aggregating into the final error message; `retryable` decides whether
    another backend may be tried; `timeout` marks a backend that went silent
    (504 rather than 502 when it is the reason the request failed).
    """

    def __init__(self, summary: str, *, retryable: bool, timeout: bool = False) -> None:
        super().__init__(summary)
        self.summary = summary
        self.retryable = retryable
        self.timeout = timeout


def _upstream_error(
    message: str, timed_out: bool, info: dict[str, Any] | None = None
) -> FirstError:
    """The 502 or 504 for a request whose backend attempts failed."""
    return (GatewayTimeout if timed_out else BadGateway)(message, info=info)


def _transport_failure(exc: BaseException, *, retryable: bool) -> _UpstreamFailure:
    """Classify a BACKEND_ERRORS exception from contacting a backend."""
    return _UpstreamFailure(
        type(exc).__name__,
        retryable=retryable,
        # asyncio.TimeoutError is TimeoutError, which aiohttp's timeouts subclass.
        timeout=isinstance(exc, TimeoutError),
    )


def _session_id(headers: Headers) -> str | None:
    """The client's session ID: the first non-empty of SESSION_HEADERS."""
    for name in SESSION_HEADERS:
        if value := headers.get(name, "").strip():
            return value
    return None


class _RelayResponse(StreamingResponse):
    """A stream that always runs ``finish``, even if its body never starts.

    Starlette does not close the body iterator, and closing (or collecting) a
    generator that never started skips its ``finally``.  So if the caller goes
    away before the first chunk is read, the body cannot clean up after itself.
    """

    def __init__(
        self,
        body: AsyncGenerator[bytes, None],
        finish: Callable[[], Awaitable[None]],
        *,
        media_type: str,
        headers: dict[str, str],
    ) -> None:
        super().__init__(body, media_type=media_type, headers=headers)
        self._body = body
        self._finish = finish

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            with anyio.CancelScope(shield=True):
                try:
                    await self._body.aclose()
                finally:
                    await self._finish()


class InferenceService:
    """
    Selects a backend, submits the request, and relays the response.
    """

    def __init__(self, request: Request, user: AuthUser) -> None:
        self.user = user
        self.request_id = get_request_id() or str(uuid.uuid4())
        self.attempt = 1
        self.estimate = TokenEstimate()
        self.session_id = _session_id(request.headers)
        self.sticky: StickyOutcome | None = None

        state = request.app.state
        self.storage_dir = state.client_state.settings.prompt_storage_dir
        self.admission_controller = cast(
            AdmissionController, state.admission_controller
        )
        self.backend_client_manager = cast(
            BackendClientManager, state.backend_client_manager
        )
        self.router_config = cast(
            RouterConfigManager, state.router_config_manager
        ).current

    def _resolve_model(self, payload: BasePayload, endpoint: str) -> ModelConfig:
        """Look up, authorize, and endpoint-check the payload's model."""
        model = self.router_config.models_by_name.get(payload.model)
        if model is None:
            model = self.router_config.models_by_alias.get(payload.model)
            if model is None:
                raise NotFound(f"Model {payload.model} does not exist.")

        enforce_permission(self.user, model)

        if model.retired:
            raise model_retired_error(model)

        if endpoint not in model.supported_endpoints:
            raise UnsupportedEndpoint(
                f"Endpoint {endpoint} not supported for {model.name}."
            )
        return model

    async def submit_inference(
        self,
        payload: BasePayload,
        endpoint: str,
        deployment_name: str | None = None,
    ) -> Response:
        """
        Send the request to `endpoint` (a normalized `supported_endpoints`
        entry) on a backend, falling over to other backends on retryable
        failures.
        """

        model = self._resolve_model(payload, endpoint)

        # Only collect backend candidates that have a client ready
        backend_candidates = get_shuffled_backends(
            model,
            deployment_name=deployment_name,
            retirement_alternatives=(
                replacement_alternatives(self.router_config, self.user, retired)
                if deployment_name
                and (retired := model.retired_deployment(deployment_name)) is not None
                and retired.replacement is not None
                else None
            ),
        )
        backend_candidates = [
            b
            for b in backend_candidates
            if b.uid in self.backend_client_manager.clients
        ]

        stats = await self.admission_controller.get_token_stats(
            model.name, self.user.id
        )
        self.estimate = payload.estimate_tokens(
            model.max_model_len,
            chars_per_token=stats.chars_per_token,
            output_estimate=stats.output_tokens,
        )
        handler = self._get_upstream_handler(payload)

        attempted = 0
        failures: list[str] = []
        # Whether every backend attempt so far ended in a timeout (-> 504).
        all_timed_out = True

        # Attempt at least once to make sure admit_request is called.
        for _ in range(max(1, min(MAX_ATTEMPTS, len(backend_candidates)))):
            t0 = time.perf_counter()
            self.sticky = None
            try:
                admitted = await admit_request(
                    self.user,
                    model,
                    self.admission_controller,
                    backend_candidates,
                    self.request_id,
                    estimated_tokens=self.estimate.total_estimated_tokens,
                    deployment_name=deployment_name,
                    charge_request=attempted == 0,
                    session_id=self.session_id,
                )
            except FirstError as exc:
                self.attempt = attempted + 1
                self._emit_inference_log(
                    endpoint,
                    model,
                    deployment_name=deployment_name,
                    outcome="admission_rejected",
                    latency_sec=time.perf_counter() - t0,
                    error=exc.info.get("reject_reason") or exc.code,
                )
                raise
            assert admitted.backend_id is not None
            backend_id = admitted.backend_id
            self.sticky = admitted.sticky

            client = self.backend_client_manager.get(backend_id)
            if client is None:
                await self._settle(model, backend_id, 0)
                backend_candidates = [
                    b for b in backend_candidates if b.uid != backend_id
                ]
                failures.append(
                    msg := f"backend {backend_id} client removed after admission"
                )
                logger.warning(msg)
                continue

            deployment = get_deployment_from_backend_id(model.deployments, backend_id)
            backend = next(b for b in deployment.backends if b.id == backend_id)
            payload.model = backend.backend_model_name

            attempted += 1
            self.attempt = attempted
            t0 = time.perf_counter()
            try:
                return await handler(
                    client, payload, endpoint, model, deployment, backend
                )
            except _UpstreamFailure as exc:
                await self._release_failed_backend(model, backend_id, deployment)
                self._emit_inference_log(
                    endpoint,
                    model,
                    deployment,
                    backend,
                    outcome="upstream_error",
                    latency_sec=time.perf_counter() - t0,
                    error=exc.summary,
                )
                if not exc.retryable:
                    raise _upstream_error(
                        f"Upstream model server failed ({exc.summary}).", exc.timeout
                    )
                all_timed_out = all_timed_out and exc.timeout
                failures.append(exc.summary)
                backend_candidates = [
                    b for b in backend_candidates if b.uid != backend_id
                ]
                logger.warning(
                    f"Backend {backend_id} failed ({exc.summary}); trying next."
                )
            except FirstError as exc:
                # Upstream 4xx: settle & propagate response without penalising the backend
                await self._settle(model, backend_id, 0)
                exc.headers[DEPLOYMENT_HEADER] = deployment.name
                self._emit_inference_log(
                    endpoint,
                    model,
                    deployment,
                    backend,
                    outcome="upstream_rejected",
                    latency_sec=time.perf_counter() - t0,
                    error=str(exc),
                )
                raise
            except Exception as exc:
                # Not an upstream failure (those raise _UpstreamFailure or a
                # FirstError): a gateway bug.  Release the reservation without
                # counting it against the backend, and let it surface as a 500
                # with its traceback (handle_uncaught_error).
                await self._settle(model, backend_id, 0)
                self._emit_inference_log(
                    endpoint,
                    model,
                    deployment,
                    backend,
                    outcome="gateway_error",
                    latency_sec=time.perf_counter() - t0,
                    error=type(exc).__name__,
                )
                raise

        notices = maintenance_notices(model.deployments)
        message = (
            f"All {attempted} backend(s) failed for model {model.name}. "
            f"Encountered: {', '.join(failures)}." + maintenance_suffix(notices)
        )
        info = {"maintenance_notices": notices}
        if attempted == 0:
            # Every admitted backend vanished from the router before it could
            # be tried: nothing failed, it is just unavailable right now.
            raise ServiceUnavailable(message, info=info)
        # Every retryable attempt failed.
        raise _upstream_error(message, all_timed_out, info)

    async def _release_failed_backend(
        self, model: ModelConfig, backend_id: str, deployment: DeploymentConfig
    ) -> None:
        """Record a backend fault and release the request's reservation."""
        await self.admission_controller.record_error(
            backend_id, deployment.router_params
        )
        await self._settle(model, backend_id, 0)

    async def _settle(
        self,
        model: ModelConfig,
        backend_id: str,
        actual_tokens: int | None,
        *,
        learn_from: TokenUsage | None = None,
    ) -> None:
        """Release this request's reservation, charging ``actual_tokens`` (None
        keeps the estimate).  One Redis round trip: the reservation's identity
        is passed along, and with ``learn_from`` (a successful request's real
        usage) the same call updates the token-estimation EWMAs.
        """
        chars_per_token, output_tokens = (
            self._token_samples(learn_from) if learn_from else (None, None)
        )
        await self.admission_controller.settle(
            self.request_id,
            actual_tokens=actual_tokens,
            model_name=model.name,
            user_id=self.user.id,
            backend_id=backend_id,
            chars_per_token_sample=chars_per_token,
            output_tokens_sample=output_tokens,
        )

    def _token_samples(self, usage: TokenUsage) -> tuple[float | None, float | None]:
        """One request's (chars-per-token, output-tokens) samples for the
        estimation EWMAs; None for a metric it cannot teach.

        chars-per-token is only learnable from requests with no images and no
        cache activity: images cost tokens with no characters, and caching
        decouples the reported input tokens from the prompt's character count
        (Anthropic omits cache reads from ``input_tokens``; OpenAI folds them
        in).  Output tokens are learned from any completion that reports them.
        """
        input_chars = self.estimate.input_chars
        images = self.estimate.input_images
        cached = bool(usage.cache_read_tokens or usage.cache_write_tokens)
        chars_per_token_sample = (
            input_chars / usage.input_tokens
            if input_chars > 0 and images == 0 and not cached and usage.input_tokens
            else None
        )
        output_tokens_sample = (
            float(usage.output_tokens) if usage.output_tokens else None
        )
        return chars_per_token_sample, output_tokens_sample

    def _get_upstream_handler(self, payload: BasePayload) -> UpstreamHandler:
        streaming = getattr(payload, "stream", False) or False
        return self._handle_streaming if streaming else self._handle_unary

    def _emit_inference_log(
        self,
        endpoint: str,
        model: ModelConfig,
        deployment: DeploymentConfig | None = None,
        backend: BackendConfig | None = None,
        *,
        deployment_name: str | None = None,
        latency_sec: float,
        outcome: InferenceOutcome = "success",
        usage: TokenUsage | None = None,
        raw_body: bytes | bytearray | None = None,
        error: str | None = None,
    ) -> None:
        """Emit one per-attempt InferenceLog. Success attempts pass ``usage`` and
        ``raw_body``; failed attempts pass ``outcome`` + ``error`` and leave
        usage null (a failed attempt rarely reports tokens).  Admission
        rejections pass no ``deployment``/``backend`` (none was chosen), only
        the pinned ``deployment_name`` if any."""
        usage = usage or TokenUsage()
        deployment_label = deployment.name if deployment else deployment_name
        INFERENCE_ATTEMPTS.labels(outcome, deployment_label or "").inc()
        log = InferenceLog(
            request_id=self.request_id,
            user_id=self.user.id,
            endpoint=endpoint,
            model=model.name,
            deployment=deployment_label,
            cluster=deployment.cluster_name if deployment else None,
            backend_id=backend.id if backend else None,
            backend_model_url=backend.model_url if backend else None,
            outcome=outcome,
            attempt=self.attempt,
            error=error,
            latency_sec=latency_sec,
            input_tokens=usage.input_tokens,
            output_tokens=usage.output_tokens,
            total_tokens=usage.total_tokens,
            cache_read_tokens=usage.cache_read_tokens,
            cache_write_tokens=usage.cache_write_tokens,
            reasoning_tokens=usage.reasoning_tokens,
            estimated_tokens=self.estimate.total_estimated_tokens,
            est_chars_per_token=self.estimate.est_chars_per_token,
            est_output_tokens=self.estimate.est_output_tokens,
            input_chars=self.estimate.input_chars,
            input_images=self.estimate.input_images,
            sticky=self.sticky.value if self.sticky else None,
        )
        log.emit(raw_body=raw_body, storage_dir=self.storage_dir)
        # Last write wins: after the request, the summary holds its final attempt.
        if (summary := get_request_summary()) is not None:
            summary.last_inference = log

    def _upstream_headers(self) -> dict[str, str]:
        headers = {UPSTREAM_USER_ID_HEADER: self.user.id}
        if self.session_id:
            headers[SESSION_HEADER] = self.session_id
        return headers

    def _raise_for_upstream_status(
        self, status_code: int, body: str, model_name: str
    ) -> NoReturn:
        """Classify a non-200 upstream response and raise the right error."""
        logger.warning(f"Backend error {status_code} for model {model_name}: {body}")
        if 400 <= status_code < 500:
            # Propagate the backend's status and content to the caller as-is,
            # coded by the status (e.g. not_found), not the default internal_error.
            exc = FirstError(
                body or f"Upstream model server returned status {status_code}.",
                status_code=status_code,
            )
            exc.code = exc.status_code.phrase.lower().replace(" ", "_")
            raise exc
        raise _UpstreamFailure(
            f"HTTP {status_code}", retryable=status_code in _RETRYABLE_STATUS
        )

    async def _handle_unary(
        self,
        client: BackendClient,
        payload: BasePayload,
        endpoint: str,
        model: ModelConfig,
        deployment: DeploymentConfig,
        backend: BackendConfig,
    ) -> Response:
        """POST to an inference backend."""

        parser = USAGE_PARSERS.get(endpoint)

        upstream_payload = payload.model_dump(exclude_unset=True, mode="json")
        if parser:
            upstream_payload = parser.prepare_request(upstream_payload)

        body = _encode_json(upstream_payload)

        t0 = time.perf_counter()
        with upstream_timer():
            try:
                response = await client.post(
                    upstream_endpoint_path(endpoint),
                    body,
                    headers=self._upstream_headers(),
                )
                async with response:
                    status_code = response.status
                    content = await response.read()
            except BACKEND_ERRORS as exc:
                logger.warning(
                    f"Request error contacting backend for model {model.name}.",
                    exc_info=True,
                )
                # A read timeout may leave the backend still processing: payloads
                # with retry_read_timeout=False must not be restarted elsewhere.
                retryable = payload.retry_read_timeout or not is_read_timeout(exc)
                raise _transport_failure(exc, retryable=retryable)

            if status_code != 200:
                self._raise_for_upstream_status(
                    status_code, content.decode(errors="replace"), model.name
                )

        latency_sec = time.perf_counter() - t0
        try:
            json_body = json.loads(content)
        except ValueError:
            json_body = None
        if not isinstance(json_body, dict):
            # The backend did the work but sent junk: an upstream fault (502),
            # not retried since the work would be repeated.
            raise _UpstreamFailure("invalid JSON body", retryable=False)
        usage = parser.parse_unary(json_body) if parser else TokenUsage()

        await self._settle(model, backend.id, usage.total_tokens or 0, learn_from=usage)
        self._emit_inference_log(
            endpoint,
            model,
            deployment,
            backend,
            outcome="success",
            usage=usage,
            latency_sec=latency_sec,
            raw_body=content,
        )
        # The backend's JSON is relayed as received, not re-encoded.
        return Response(
            content,
            status_code=status_code,
            media_type="application/json",
            headers={DEPLOYMENT_HEADER: deployment.name},
        )

    async def _handle_streaming(
        self,
        client: BackendClient,
        payload: BasePayload,
        endpoint: str,
        model: ModelConfig,
        deployment: DeploymentConfig,
        backend: BackendConfig,
    ) -> StreamingResponse:
        """POST to an inference backend and relay the SSE stream to the caller."""

        parser = USAGE_PARSERS.get(endpoint)

        upstream_payload = payload.model_dump(exclude_unset=True, mode="json")
        upstream_payload["stream"] = True
        if parser:
            upstream_payload = parser.prepare_request(upstream_payload)

        body = _encode_json(upstream_payload)
        error_body = b""

        t0 = time.perf_counter()
        with upstream_timer():  # until the backend's response headers
            try:
                response = await client.post(
                    upstream_endpoint_path(endpoint),
                    body,
                    headers=self._upstream_headers(),
                )
                if response.status != 200:
                    async with response:
                        error_body = await response.read()
            except BACKEND_ERRORS as exc:
                logger.warning(
                    f"Request error contacting backend for model {model.name}.",
                    exc_info=True,
                )
                raise _transport_failure(exc, retryable=True)

            if response.status != 200:
                self._raise_for_upstream_status(
                    response.status, error_body.decode(errors="replace"), model.name
                )

        content = bytearray()
        # Set when the backend breaks the stream after the 200 (too late to
        # fail over).  A client disconnect closes the relay instead.
        broken: str | None = None
        ended = False
        finished = False

        async def _finish() -> None:
            """Close the upstream response, settle and log; only acts once."""
            nonlocal finished
            if finished:
                return
            finished = True
            close_stream(response, abandoned=not ended and broken is None)
            with anyio.CancelScope(shield=True):
                # Whatever arrived, however the stream ended (completed,
                # broken by the backend, or closed by a client disconnect,
                # possibly before the relay read anything).
                usage = TokenUsage()
                if parser:
                    t_scan = time.perf_counter()
                    usage = parser.parse_stream(
                        *usage_events(content, first=parser.needs_first)
                    )
                    if (
                        usage.total_tokens is None
                        and len(content) >= NO_USAGE_LOG_BYTES
                    ):
                        scan_ms = 1e3 * (time.perf_counter() - t_scan)
                        ending = (
                            "completed"
                            if ended
                            else f"broken: {broken}"
                            if broken
                            else "client disconnected"
                        )
                        # A backend that sent a long stream without usage
                        # is an error; a client that hung up early (e.g.
                        # Stop in a chat UI) only cut the stream short.
                        logger.log(
                            logging.ERROR if ended or broken else logging.WARNING,
                            f"No token usage in a {len(content) / 2**20:.1f} "
                            f"MB {endpoint} stream from backend "
                            f"{backend.id} for model {model.name} "
                            f"({ending}); the usage scan took {scan_ms:.1f} ms.",
                        )
                if broken:
                    await self.admission_controller.record_error(
                        backend.id, deployment.router_params
                    )
                    # Unknown usage keeps the estimate charged: the
                    # backend did generate tokens before it failed.
                    actual = usage.total_tokens or None
                else:
                    actual = usage.total_tokens or 0
                # A truncated completion would skew the EWMAs.
                await self._settle(
                    model,
                    backend.id,
                    actual,
                    learn_from=None if broken else usage,
                )
                self._emit_inference_log(
                    endpoint,
                    model,
                    deployment,
                    backend,
                    outcome="upstream_error" if broken else "success",
                    usage=usage,
                    latency_sec=time.perf_counter() - t0,
                    raw_body=content,  # not copied
                    error=broken,
                )

        async def _relay() -> AsyncGenerator[bytes, None]:
            nonlocal content, broken, ended
            try:
                # Whatever each socket read returned: one or more SSE events.
                async for chunk in response.content.iter_any():
                    content += chunk
                    yield chunk
                ended = True
            except BACKEND_ERRORS as exc:
                broken = type(exc).__name__
                logger.warning(
                    f"Backend {backend.id} broke the stream for model "
                    f"{model.name} mid-response ({broken})."
                )
                raise  # abort the client's stream rather than end it cleanly
            finally:
                await _finish()

        return _RelayResponse(
            _relay(),
            _finish,
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "X-Accel-Buffering": "no",
                DEPLOYMENT_HEADER: deployment.name,
            },
        )


async def get_inference_service(request: Request, user: AuthUser) -> InferenceService:
    """Build the per-request service on the event loop.

    FastAPI runs a non-async dependency, such as the class itself, in its
    thread pool: a thread hop per request, queued behind a 40-thread limiter.
    """
    return InferenceService(request, user)


InferenceServiceDep = Annotated[InferenceService, Depends(get_inference_service)]
