"""
End-to-end integration of PilotSubmitter against a real first-pilot
subprocess (real NGINX, real mTLS) driven through the LocalSchedulerAdapter
fixture.

Skipped automatically when nginx is not on PATH. Skipped on Windows since
the pilot uses POSIX process groups + SIGTERM.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import socket
import ssl
import sys
import time
from collections.abc import AsyncIterator, Callable, Iterator
from datetime import datetime, timezone
from pathlib import Path
from shutil import which
from tempfile import TemporaryDirectory
from typing import Any

import httpx
import pytest
import yaml

from first_common.schema.base_scheduler import SchedulerJobState
from first_common.schema.pilot import (
    PILOT_SERVER_CN,
    AddressInfo,
    PilotClientRole,
    PilotJobStatus,
    PilotResources,
)
from first_common.schema.resources.read import PilotJob
from first_common.schema.types import (
    HealthCheckParams,
    HealthCheckResult,
    NodeMonitorConfig,
    PilotConfig,
    ReplicaState,
    ResolvedLaunchSpec,
)
from first_gateway.services.pilot_submitter import PilotSubmitter
from tests.fixtures.local_scheduler import (
    LocalSchedulerAdapter,
    make_mock_pilot_env,
)
from tests.fixtures.pki import PILOT_TEST_CLUSTER, PilotPKI, loopback_interface

pytestmark = [
    pytest.mark.skipif(which("nginx") is None, reason="nginx not installed"),
    pytest.mark.skipif(sys.platform == "win32", reason="POSIX-only"),
]


# A bash one-liner that becomes the replica process: a stdlib HTTP server
# bound to a Unix domain socket, answering 200 on GET /health and /metrics and
# on any POST. Every response carries X-Mock-Replica so tests can tell that a
# request reached the replica rather than being answered by NGINX. Rendered by
# Replica._render_script as Jinja (only `runtime.uds` is interpolated here).
_MOCK_REPLICA_SCRIPT = """\
#!/bin/bash
exec python -c '
import http.server, socket
class H(http.server.BaseHTTPRequestHandler):
    def reply(self, code):
        self.send_response(code)
        self.send_header("X-Mock-Replica", "1")
        self.send_header("Content-Length", "0")
        self.end_headers()
    def do_GET(self):
        self.reply(200 if self.path in ("/health", "/metrics") else 404)
    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        self.reply(200)
    def log_message(self, *a, **kw): pass
class S(http.server.HTTPServer):
    address_family = socket.AF_UNIX
S("{{ runtime.uds }}", H).serve_forever()
'
"""


def _free_port_window(n: int = 2) -> int:
    """
    Find a base port P such that P, P+1, ..., P+n-1 are all bindable on
    127.0.0.1. The pilot uses external_port for nginx and +1 for the internal
    control API (replicas now listen on Unix domain sockets, not ports).
    Picking only the first slot is racy, so we reserve the whole window.
    """
    for _ in range(100):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s0:
            s0.bind(("127.0.0.1", 0))
            base = int(s0.getsockname()[1])
        held: list[socket.socket] = []
        try:
            for off in range(1, n):
                s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                s.bind(("127.0.0.1", base + off))
                held.append(s)
            return base
        except OSError:
            continue
        finally:
            for s in held:
                s.close()
    raise RuntimeError(f"could not find {n} contiguous free ports")


@pytest.fixture
def workdir(request: pytest.FixtureRequest) -> Iterator[Path]:
    with TemporaryDirectory(prefix="pilot-it-") as td:
        path = Path(td).resolve()  # macOS: /var -> /private/var
        yield path
        if request.session.testsfailed:
            for log in sorted(path.rglob("*.log")):
                rel = log.relative_to(path)
                sys.stderr.write(f"\n--- {rel} ---\n{log.read_text()}\n")


@pytest.fixture
def pilot_config(workdir: Path, pilot_pki: PilotPKI) -> PilotConfig:
    return _make_pilot_config(workdir, pilot_pki, PILOT_TEST_CLUSTER)


def _make_pilot_config(workdir: Path, pilot_pki: PilotPKI, cluster: str) -> PilotConfig:
    external_port = _free_port_window(2)
    # The cluster's pre-staged runtime config: just the CA and server cert;
    # the submitter supplies everything job-specific as PILOT_* overrides.
    config_path = workdir / f"pilot-config-{cluster}.yaml"
    config_path.write_text(yaml.safe_dump(pilot_pki.runtime_config(cluster)))
    return PilotConfig.model_validate(
        {
            "scheduler_adapter": (
                "first_gateway.platforms.schedulers."
                "globus_compute_pbs.GlobusComputePBSAdapter"
            ),
            "scheduler_config": {},
            "job_walltime_min": 60,
            "queue": "test",
            "account": "test",
            "max_num_nodes": 8,
            "max_nodes_per_job": 8,
            "gpus_per_node": 8,
            "scheduler_flags": "",
            "workdir": str(workdir),
            "external_port": external_port,
            "nginx_path": which("nginx"),
            "ip_allowlist": ["127.0.0.1/32"],
            # The local scheduler provides no PBS nodefile. Select local
            # discovery explicitly; a missing configured nodefile is an error.
            "node_file_env": "",
            "submit_script_preamble": "#!/bin/bash\nset -eu",
            "pilot_path": "/test/first-pilot",
            "pilot_config_path": str(config_path),
        }
    )


@pytest.fixture
async def scheduler(workdir: Path) -> AsyncIterator[LocalSchedulerAdapter]:
    env = make_mock_pilot_env(workdir / "bin")
    adapter = LocalSchedulerAdapter(extra_env=env)
    try:
        yield adapter
    finally:
        adapter.close()


@pytest.fixture
def submitter(
    pilot_config: PilotConfig, scheduler: LocalSchedulerAdapter
) -> PilotSubmitter:
    return PilotSubmitter(pilot_config, scheduler)


def _make_pilot_job(name: str, cluster: str = PILOT_TEST_CLUSTER) -> PilotJob:
    return PilotJob(
        kind="PilotJob",
        name=name,
        uid=1,
        created_at=datetime.now(timezone.utc),
        scheduler_job_id="",
        cluster_name=cluster,
        scheduler_state=SchedulerJobState.pending_submit,
        manager_url="",
        manager_health=HealthCheckResult.unknown,
        resources=PilotResources(hosts=[]),
        claimed_gpu_ids=[],
        assigned_replicas=[],
        walltime_min=60,
        num_nodes=1,
        gpus_per_node=2,
    )


def _control_client(pilot_pki: PilotPKI, base_url: str) -> httpx.AsyncClient:
    """An mTLS client holding the control identity, as the controller does."""
    ctx = pilot_pki.client_context(pilot_pki.clients[PilotClientRole.control])
    return httpx.AsyncClient(verify=ctx, base_url=base_url, timeout=10.0)


def _control_base_url(addr: AddressInfo) -> str:
    # nginx always binds loopback alongside the configured interfaces.
    return f"https://127.0.0.1:{addr.external_port}{addr.control_path.rstrip('/')}"


async def _wait_for_jsonl(
    path: Path, ready: Callable[[list[dict[str, Any]]], bool], timeout: float = 15.0
) -> list[dict[str, Any]]:
    """Read an append-only JSONL audit file once `ready` accepts its records."""
    deadline = time.monotonic() + timeout
    records: list[dict[str, Any]] = []
    while time.monotonic() < deadline:
        if path.exists():
            records = [
                json.loads(line) for line in path.read_text().splitlines() if line
            ]
            if ready(records):
                return records
        await asyncio.sleep(0.05)
    raise AssertionError(f"{path} never satisfied the check; got {records}")


async def _submit_and_wait_ready(
    submitter: PilotSubmitter,
    scheduler: LocalSchedulerAdapter,
    name: str,
    cluster: str = PILOT_TEST_CLUSTER,
) -> AddressInfo:
    result = await submitter.submit(_make_pilot_job(name, cluster))
    assert result.job_name.endswith(name)

    # Sees QUEUED before the pilot writes its readyfile, RUNNING after.
    statuses = await submitter.get_statuses()
    assert [s.state for s in statuses] == [SchedulerJobState.queued] or [
        s.state for s in statuses
    ] == [SchedulerJobState.running]

    async def _ready() -> bool:
        return name in await submitter.list_ready_endpoints()

    deadline = time.monotonic() + 15.0
    while time.monotonic() < deadline:
        if await _ready():
            break
        await asyncio.sleep(0.05)
    else:
        # Dump all logs while the subprocess (and its tmpdirs) are still alive.
        workdir = submitter.pilot_config.workdir
        for log in sorted(workdir.rglob("*.log")):
            rel = log.relative_to(workdir)
            sys.stderr.write(f"\n--- {rel} ---\n{log.read_text()}\n")
        raise AssertionError(f"pilot {name} never wrote its readyfile")

    statuses = await submitter.get_statuses()
    assert statuses[0].state == SchedulerJobState.running

    [endpoint] = await submitter.get_endpoints(name)
    return endpoint


async def test_submit_brings_endpoint_online(
    submitter: PilotSubmitter,
    scheduler: LocalSchedulerAdapter,
    pilot_pki: PilotPKI,
) -> None:
    """PilotSubmitter.submit → real pilot → readyfile → gateway can mTLS in."""
    addr = await _submit_and_wait_ready(submitter, scheduler, "alpha")

    base_url = _control_base_url(addr)
    async with _control_client(pilot_pki, base_url) as client:
        resp = await client.get("/status")
        assert resp.status_code == 200
        status = PilotJobStatus.model_validate(resp.json())
        assert status.replicas == []
        assert any(g.name == "MockGPU" for h in status.resources.hosts for g in h.gpus)


FORGED_REQUEST_ID = "f" * 32


async def _start_mock_replica(client: httpx.AsyncClient, name: str) -> None:
    """POST /start-replica for a mock replica and wait until it is ready."""
    start_req = {
        "name": name,
        "deployment_name": "depl",
        "launch_spec": ResolvedLaunchSpec(
            served_model_name="mock",
            gpus_per_node=1,
            num_nodes=1,
            max_model_len=None,
            env={},
            parameters={},
            serve_script_template=_MOCK_REPLICA_SCRIPT,
            pre_stop_script_template=None,
            post_stop_script_template=None,
            max_startup_sec=20,
            max_unhealthy_sec=None,
            pre_stop_timeout_sec=20.0,
            post_stop_timeout_sec=50.0,
            health_check=HealthCheckParams(url="http://localhost/health"),
        ).model_dump(mode="json"),
        "gpu_indices": [(0, 0)],
        "supported_endpoints": ["chat/completions"],
        "prometheus_metrics_path": "/metrics",
    }
    # A forged correlation ID: NGINX must replace it with its own.
    r = await client.post(
        "/start-replica", json=start_req, headers={"X-Request-ID": FORGED_REQUEST_ID}
    )
    assert r.status_code == 200, r.text

    async def _ready() -> bool:
        try:
            s = PilotJobStatus.model_validate((await client.get("/status")).json())
        except httpx.TransportError:
            return False
        return any(
            rep.name == name and rep.state == ReplicaState.ready for rep in s.replicas
        )

    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if await _ready():
            return
        await asyncio.sleep(0.05)
    logs = (await client.get(f"/logs/{name}")).text
    raise AssertionError(f"replica {name} never became ready; logs:\n{logs}")


async def test_replica_lifecycle(
    submitter: PilotSubmitter,
    scheduler: LocalSchedulerAdapter,
    pilot_pki: PilotPKI,
    workdir: Path,
) -> None:
    """start_replica → poll until ready → logs → stop_replica."""
    addr = await _submit_and_wait_ready(submitter, scheduler, "beta")

    base_url = _control_base_url(addr)
    async with _control_client(pilot_pki, base_url) as client:
        await _start_mock_replica(client, "r0")

        logs_resp = await client.get("/logs/r0")
        assert logs_resp.status_code == 200
        assert isinstance(logs_resp.json(), str)

        r = await client.get("/status")
        assert r.status_code == 200, r.text
        assert "Replica r0 ready" in r.json()["replicas"][0]["state_message"]

        stop = await client.post("/stop-replica/r0")
        assert stop.status_code == 200

        s_after = PilotJobStatus.model_validate((await client.get("/status")).json())
        assert all(rep.name != "r0" for rep in s_after.replicas)

    # The replica workdir outlives the replica: the script it ran is on record.
    serve_script = (workdir / "replicas" / "r0" / "serve.sh").read_text()
    assert "exec python -c" in serve_script

    # NGINX's audit line carries the authenticated subject.
    start_request = "POST /control/start-replica HTTP/1.1"
    access = await _wait_for_jsonl(
        workdir / "audit" / "beta.control-access.jsonl",
        lambda records: any(r["request"] == start_request for r in records),
    )
    control_dn = f"CN={PilotClientRole.control.value}"
    assert all(record["client_dn"] == control_dn for record in access)
    assert all(record["uri"].startswith("/control/") for record in access)

    # One key joins who called (audit line) to what ran (pilot log).
    (start,) = [r for r in access if r["request"] == start_request]
    request_id = start["request_id"]
    assert re.fullmatch(r"[0-9a-f]{32}", request_id)
    pilot_log = "".join(
        log.read_text() for log in workdir.rglob("*.log") if log.is_file()
    )
    assert re.search(
        rf"starting replica r0 on uds .*request_id={request_id}\)", pilot_log
    )
    assert FORGED_REQUEST_ID not in pilot_log
    audit_text = (workdir / "audit" / "beta.control-access.jsonl").read_text()
    assert FORGED_REQUEST_ID not in audit_text


# Where a request ended up. Each "allowed" outcome is identified positively by
# its upstream, so a request cannot pass as allowed just because NGINX failed
# it with some status other than 403.
DENIED = "denied: NGINX 403"
CONTROL_API = "reached the pilot control API"
REPLICA = "reached the replica"
NOT_EXPOSED = "not exposed: NGINX 404"


def _outcome(resp: httpx.Response) -> str:
    if resp.headers.get("x-mock-replica") == "1":
        return REPLICA
    if resp.headers.get("content-type", "").startswith("application/json"):
        return CONTROL_API  # NGINX's own responses are HTML
    if resp.status_code == 403:
        return DENIED
    if resp.status_code == 404:
        return NOT_EXPOSED
    return f"unexpected: {resp.status_code} {resp.text[:200]!r}"


# (caller, method, raw request target, expected outcome). Targets are sent
# byte-for-byte as written, so the dot-segment, double-slash and %2e cases
# reach NGINX un-normalized and exercise its $uri normalization.
_AUTHZ_MATRIX = [
    ("control", "GET", "/control/status", CONTROL_API),
    ("control", "POST", "/control/start-replica", CONTROL_API),
    ("control", "POST", "/control/stop-replica/nonexistent", CONTROL_API),
    ("control", "GET", "/control/logs/r0", CONTROL_API),
    ("control", "POST", "/replicas/r0/v1/chat/completions", REPLICA),
    ("control", "GET", "/replicas/r0/metrics", REPLICA),
    # The bypass targets below do route to the control API once normalized:
    ("control", "POST", "/replicas/x/../../control/start-replica", CONTROL_API),
    ("control", "POST", "//control/start-replica", CONTROL_API),
    ("control", "POST", "/replicas/%2e%2e/control/start-replica", CONTROL_API),
    ("router", "POST", "/replicas/r0/v1/chat/completions", REPLICA),
    ("router", "GET", "/replicas/r0/metrics", REPLICA),
    # Authorized for /replicas/, but only the paths the mock replica's model
    # declares (chat/completions) and its metrics path are proxied.
    ("router", "POST", "/replicas/r0/v1/messages", NOT_EXPOSED),
    ("router", "GET", "/replicas/r0/health", NOT_EXPOSED),
    ("router", "GET", "/replicas/r0/v1/chat/completions/x", NOT_EXPOSED),
    ("router", "GET", "/replicas/r0/", NOT_EXPOSED),
    ("router", "GET", "/replicas/r0/metrics/../openapi.json", NOT_EXPOSED),
    ("control", "GET", "/replicas/r0/openapi.json", NOT_EXPOSED),
    ("router", "GET", "/control/logs/r0", CONTROL_API),
    ("router", "POST", "/control/start-replica", DENIED),
    ("router", "POST", "/control/stop-replica/r0", DENIED),
    ("router", "GET", "/control/status", DENIED),
    ("router", "POST", "/control/logs/r0", DENIED),
    ("router", "POST", "/replicas/x/../../control/start-replica", DENIED),
    ("router", "POST", "//control/start-replica", DENIED),
    ("router", "POST", "/replicas/%2e%2e/control/start-replica", DENIED),
    ("router", "GET", "/replicas/%2e%2e/control/status", DENIED),
    ("metrics", "GET", "/replicas/r0/metrics", REPLICA),
    ("metrics", "POST", "/replicas/r0/v1/chat/completions", DENIED),
    ("metrics", "GET", "/replicas/r0/health", DENIED),
    ("metrics", "GET", "/control/status", DENIED),
    ("metrics", "GET", "/control/logs/r0", DENIED),
    ("metrics", "POST", "/control/start-replica", DENIED),
    ("metrics", "GET", "/replicas/x/../../control/metrics", DENIED),
    ("unknown", "GET", "/control/status", DENIED),
    ("unknown", "GET", "/control/logs/r0", DENIED),
    ("unknown", "POST", "/replicas/r0/v1/chat/completions", DENIED),
    ("unknown", "GET", "/replicas/r0/metrics", DENIED),
    # A metrics role passes authorization but an unknown incarnation has no route.
    ("metrics", "GET", f"/node-metrics/{'a' * 32}/0/metrics", NOT_EXPOSED),
    ("metrics", "POST", f"/node-metrics/{'a' * 32}/0/metrics", DENIED),
    ("metrics", "GET", f"/node-metrics/{'a' * 32}/00/metrics", DENIED),
    ("router", "GET", f"/node-metrics/{'a' * 32}/0/metrics", DENIED),
    ("control", "GET", f"/node-metrics/{'a' * 32}/0/metrics", DENIED),
    ("control", "GET", f"/control//node-metrics/{'a' * 32}/0/metrics", DENIED),
    ("unknown", "GET", f"/node-metrics/{'a' * 32}/0/metrics", DENIED),
]


async def test_idle_pilot_proxies_node_metrics_and_retains_failed_target(
    submitter: PilotSubmitter,
    scheduler: LocalSchedulerAdapter,
    pilot_pki: PilotPKI,
    workdir: Path,
) -> None:
    sampler = workdir / "sampler"
    sampler.write_text(
        f"#!{sys.executable}\n"
        """\
import argparse
import os
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument("--interface")
p.add_argument("--port", type=int)
p.add_argument("--head-ip")
p.add_argument("--token-file", type=Path)
a = p.parse_args()
token = a.token_file.read_text().strip()
assert os.environ["FIRST_PILOT_ACCESS_LOG"] == str(
    Path(__file__).parent / "audit" / "nmetrics.access.log"
)

class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        good = (self.path == "/metrics"
                and self.client_address[0] == a.head_ip
                and self.headers.get("X-First-Node-Monitor-Token") == token
                and self.headers.get("X-Client-Injected") is None
                and self.headers.get("Content-Length") is None)
        self.send_response(200 if good else 403)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.end_headers()
        if good:
            self.wfile.write(b"test_node_counter 3\\n")

with HTTPServer((a.head_ip, a.port), Handler) as server:
    server.timeout = 0.1
    while not Path(__file__).with_name("stop-sampler").exists():
        server.handle_request()
"""
    )
    sampler.chmod(0o700)
    submitter.pilot_config.node_monitor = NodeMonitorConfig(
        executable=sampler,
        sha256=hashlib.sha256(sampler.read_bytes()).hexdigest(),
        interface=loopback_interface(),
        port=_free_port_window(),
    )
    addr = await _submit_and_wait_ready(submitter, scheduler, "nmetrics")
    async with _control_client(pilot_pki, _control_base_url(addr)) as control:
        status = PilotJobStatus.model_validate((await control.get("status")).json())
    assert status.node_monitor_incarnation is not None
    assert not status.replicas
    context = pilot_pki.client_context(pilot_pki.clients[PilotClientRole.metrics])
    route = f"/node-metrics/{status.node_monitor_incarnation}/0/metrics"
    async with httpx.AsyncClient(verify=context, base_url=addr.base_url) as metrics:
        async with asyncio.timeout(10):
            while True:
                response = await metrics.request(
                    "GET",
                    route + "?ignored=query",
                    headers={
                        "X-First-Node-Monitor-Token": "not-the-pilot-token",
                        "X-Client-Injected": "not-forwarded",
                    },
                    content=b"not-forwarded",
                )
                if response.status_code not in (404, 502):
                    break
                await asyncio.sleep(0.05)
        (workdir / "stop-sampler").touch()
        async with asyncio.timeout(10):
            while (await metrics.get(route)).status_code != 502:
                await asyncio.sleep(0.05)
    async with _control_client(pilot_pki, _control_base_url(addr)) as control:
        after = PilotJobStatus.model_validate((await control.get("status")).json())
        assert after.node_monitor_incarnation == status.node_monitor_incarnation
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain; version=0.0.4")
    assert response.text == "test_node_counter 3\n"


async def test_authorization_matrix(
    submitter: PilotSubmitter,
    scheduler: LocalSchedulerAdapter,
    pilot_pki: PilotPKI,
    workdir: Path,
    subtests: pytest.Subtests,
) -> None:
    """
    Pilot NGINX authorizes each request by client certificate subject.

    One pilot and replica serve the whole matrix; each row is a subtest.
    """
    submitter.pilot_config.node_monitor = NodeMonitorConfig(
        executable=workdir / "missing-sampler",
        sha256="0" * 64,
        interface=loopback_interface(),
        port=_free_port_window(),
    )
    addr = await _submit_and_wait_ready(submitter, scheduler, "gamma")
    async with _control_client(pilot_pki, _control_base_url(addr)) as control:
        status = PilotJobStatus.model_validate((await control.get("status")).json())
        assert status.node_monitor_incarnation is not None
        await _start_mock_replica(control, "r0")

    base_url = f"https://127.0.0.1:{addr.external_port}"
    identities = {role.name: pilot_pki.clients[role] for role in PilotClientRole}
    identities["unknown"] = pilot_pki.unknown_client
    clients = {
        caller: httpx.AsyncClient(
            verify=pilot_pki.client_context(identity), base_url=base_url, timeout=10
        )
        for caller, identity in identities.items()
    }
    assert set(clients) == {caller for caller, *_ in _AUTHZ_MATRIX}

    async def send(caller: str, method: str, target: str) -> httpx.Response:
        # httpx would normalize "..", "//" and friends in a URL; the "target"
        # extension puts `target` on the request line verbatim.
        return await clients[caller].request(
            method,
            "/",
            json={} if method == "POST" else None,
            extensions={"target": target.encode()},
        )

    try:
        # Canary: NGINX rejects a target that climbs above the root with 400.
        # A 200 here would mean the client normalized the path before sending,
        # so the bypass rows below would prove nothing.
        canary = await send("control", "GET", "/../control/status")
        assert canary.status_code == 400, canary.text

        for caller, method, target, expected in _AUTHZ_MATRIX:
            with subtests.test(f"{caller} {method} {target}"):
                assert _outcome(await send(caller, method, target)) == expected

        # Exercise real proxy requests with synthetic values that must never
        # be copied into either NGINX access log (even where the backend can see them).
        canary_headers = {
            "Authorization": "Bearer log-header-canary",
            "Referer": "https://example.test/?log-referrer-canary",
        }
        response = await clients["control"].get(
            "/control/status?log-query-canary=1", headers=canary_headers
        )
        assert response.status_code == 200
        response = await clients["router"].post(
            "/replicas/r0/v1/chat/completions?log-query-canary=1",
            json={"prompt": "log-body-canary"},
            headers=canary_headers,
        )
        assert response.status_code == 200

        # The enabled monitor's binary is absent. It can neither keep the pilot
        # offline nor return successful zero/stale samples for the assigned node.
        unavailable = await send(
            "metrics",
            "GET",
            f"/node-metrics/{status.node_monitor_incarnation}/0/metrics",
        )
        assert unavailable.status_code == 404
    finally:
        for client in clients.values():
            await client.aclose()

    with subtests.test("server certificate presented as a client certificate"):
        ctx = pilot_pki.client_context(pilot_pki.server)
        async with httpx.AsyncClient(verify=ctx, base_url=base_url) as client:
            resp = await client.get("/control/status")
        # NGINX completes the handshake even when client verification fails
        # (here: serverAuth-only EKU) and then rejects every request with 400.
        assert resp.status_code == 400
        assert "The SSL certificate error" in resp.text

    # Flush both NGINX workers before checking that the canary values are absent.
    await asyncio.to_thread(scheduler.close)

    with subtests.test("rejected control requests are audited"):
        # Neither rejection reaches the /control/ location: the role check and
        # the client-certificate check both answer at server level.
        def rejections(records: list[dict[str, Any]]) -> list[tuple[str, str, int]]:
            return [
                (r["client_dn"], r["request"], r["status"])
                for r in records
                if r["status"] != 200
            ]

        denied = (
            f"CN={PilotClientRole.router.value}",
            "POST /control/start-replica HTTP/1.1",
            403,
        )
        bad_cert = (f"CN={PILOT_SERVER_CN}", "GET /control/status HTTP/1.1", 400)
        records = await _wait_for_jsonl(
            workdir / "audit" / "gamma.control-access.jsonl",
            lambda records: {denied, bad_cert} <= set(rejections(records)),
        )
        assert all(r["uri"].startswith("/control/") for r in records)

    with subtests.test("proxy timings and classes without raw request data"):
        path = workdir / "audit" / "gamma.access.log"
        traffic = {"inference", "control", "metrics"}
        records = await _wait_for_jsonl(
            path,
            lambda rows: (
                {
                    r["traffic"]
                    for r in rows
                    if r["status"] == 200 and r["upstream_status"] == "200"
                }
                >= traffic
            ),
        )
        for name in traffic:
            row = next(
                r for r in records if r["traffic"] == name and r["status"] == 200
            )
            assert row["upstream_status"] == "200"
            assert (
                isinstance(row["body_bytes_sent"], int) and row["body_bytes_sent"] >= 0
            )
            assert row["request_time"] >= 0
            for phase in ("connect", "header", "response"):
                assert re.fullmatch(r"\d+\.\d{3}", row[f"upstream_{phase}_time"])
        denied_log = next(
            r for r in records if r["traffic"] == "control" and r["status"] == 403
        )
        assert all(
            denied_log[k] == ""
            for k in (
                "upstream_status",
                "upstream_connect_time",
                "upstream_header_time",
                "upstream_response_time",
            )
        )
        audit_path = workdir / "audit" / "gamma.control-access.jsonl"
        for log in (path, audit_path):
            raw = log.read_text()
            assert not any(
                key in raw
                for key in (
                    "log-header-canary",
                    "log-referrer-canary",
                    "log-query-canary",
                    "log-body-canary",
                )
            )


async def test_server_name_pins_cluster(
    workdir: Path, scheduler: LocalSchedulerAdapter, pilot_pki: PilotPKI
) -> None:
    """
    A pilot is accepted only by clients of its own cluster: a server certificate
    from another cluster (same CA) fails the handshake, before any request.
    """
    submitter = PilotSubmitter(
        _make_pilot_config(workdir, pilot_pki, "beta"), scheduler
    )
    addr = await _submit_and_wait_ready(submitter, scheduler, "delta", "beta")
    # Dialed by IP, as the gateway does; the name is never resolved.
    base_url = f"https://{addr.ip}:{addr.external_port}"
    control = pilot_pki.clients[PilotClientRole.control]

    async def status(ctx: ssl.SSLContext) -> httpx.Response:
        async with httpx.AsyncClient(verify=ctx, base_url=base_url) as client:
            return await client.get("/control/status")

    assert (await status(pilot_pki.client_context(control, "beta"))).is_success

    # Another cluster's context: the beta certificate does not name alpha.
    with pytest.raises(
        httpx.ConnectError,
        match=r"Hostname mismatch.*'alpha\.first-pilot\.internal'",
    ):
        await status(pilot_pki.client_context(control, "alpha"))

    # A missed call site with an unpinned context fails closed: the
    # certificate has no IP SAN.
    plain = ssl.create_default_context(cafile=pilot_pki.ca_crt)
    plain.load_cert_chain(control.crt, control.key)
    with pytest.raises(httpx.ConnectError, match="certificate verify failed"):
        await status(plain)

    # Neither failed handshake reached NGINX's request log.
    assert (await status(pilot_pki.client_context(control, "beta"))).is_success
    records = await _wait_for_jsonl(
        workdir / "audit" / "delta.control-access.jsonl",
        lambda records: len(records) >= 2,
    )
    assert [r["status"] for r in records] == [200, 200]
