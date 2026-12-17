import re
import shutil
import subprocess
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from ipaddress import IPv4Network
from pathlib import Path

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from pydantic import ValidationError

from first_common.schema.pilot import (
    PilotClientRole,
    PilotRuntimeConfig,
    ReplicaStartRequest,
)
from first_common.schema.types import NodeMonitorConfig
from first_pilot.nginx_manager import (
    NginxManager,
    NodeMonitorProxy,
    ReplicaUpstream,
    check_server_cert_expiry,
)

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _self_signed(not_after: datetime) -> tuple[str, str]:
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "first-pilot")])
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(not_after - timedelta(days=30))
        .not_valid_after(not_after)
        .sign(key, hashes.SHA256())
    )
    cert_pem = cert.public_bytes(serialization.Encoding.PEM).decode()
    key_pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()
    return cert_pem, key_pem


def _runtime_config(tmp_path: Path) -> PilotRuntimeConfig:
    crt, key = _self_signed(datetime.now(timezone.utc) + timedelta(days=1))
    return PilotRuntimeConfig(
        ca_crt=crt,
        server_crt=crt,
        server_key=key,
        external_port=18443,
        nginx_path=Path(shutil.which("nginx") or "/usr/sbin/nginx"),
        ip_allowlist=[IPv4Network("192.0.2.10/32")],
        workdir=tmp_path,
        node_file_env="TEST_NODEFILE",
        num_nodes=1,
        gpus_per_node=1,
        job_name="test-pilot",
        cluster="alpha",
        walltime_min=60,
        network_interfaces=["hsn0", "hsn1"],
        queue="prod",
        account="TestAcct",
    )


@pytest.fixture
def manager(tmp_path: Path) -> NginxManager:
    return NginxManager(
        _runtime_config(tmp_path), tmp_path / "nginx", ["192.0.2.1", "192.0.2.2"]
    )


def test_rendered_config_listens_on_loopback_and_interfaces_only(
    manager: NginxManager,
) -> None:
    rendered = manager.render_config([])
    assert re.findall(r"^\s*(listen .*)$", rendered, re.MULTILINE) == [
        "listen 127.0.0.1:18443 ssl;",
        "listen 192.0.2.1:18443 ssl;",
        "listen 192.0.2.2:18443 ssl;",
    ]


def test_loopback_interface_is_not_listened_twice(tmp_path: Path) -> None:
    manager = NginxManager(
        _runtime_config(tmp_path), tmp_path / "nginx", ["192.0.2.1", "127.0.0.1"]
    )
    assert manager.listen_ips == ["127.0.0.1", "192.0.2.1"]


@pytest.mark.parametrize("ip", ["0.0.0.0 ssl; listen 80", "hsn0", "::1", ""])
def test_unsafe_listen_address_is_refused(tmp_path: Path, ip: str) -> None:
    with pytest.raises(ValueError):
        NginxManager(_runtime_config(tmp_path), tmp_path / "nginx", [ip])


def _block(rendered: str, header: str) -> str:
    return rendered.split(header + " {", 1)[1].split("}", 1)[0]


@pytest.mark.parametrize(
    ("filename", "body_size", "gateway_location", "connect_timeout"),
    [
        ("nginx.conf", "16m", "location /", "600"),
        (
            "nginx.prod.conf.example",
            "20M",
            "location ~ ^/(api|resource_server)/",
            # Loopback replicas: a slow connect is a dead replica, fail over.
            "5",
        ),
    ],
)
def test_gateway_frontdoor_templates_allow_large_silent_prefill(
    filename: str, body_size: str, gateway_location: str, connect_timeout: str
) -> None:
    config = (Path(__file__).resolve().parents[1] / "deploy" / filename).read_text()
    server_preamble = re.split(r"(?m)^server \{", config, maxsplit=1)[1].split(
        "location", 1
    )[0]
    assert re.findall(r"client_max_body_size\s+(\w+);", server_preamble) == [body_size]
    proxy = _block(config, gateway_location)
    for name in ("proxy_read_timeout", "proxy_send_timeout", "send_timeout"):
        assert re.findall(rf"\b{name}\s+(\d+)s;", proxy) == ["900"]
    assert re.findall(r"proxy_connect_timeout\s+(\d+)s;", proxy) == [connect_timeout]
    assert "proxy_buffering off;" in proxy


def test_rendered_config_authorizes_by_client_role(manager: NginxManager) -> None:
    rendered = manager.render_config(
        [ReplicaUpstream("org/model", "/tmp/model.sock", ("/v1/chat/completions",))]
    )

    assert "ssl_verify_client on;" in rendered
    assert "ssl_verify_depth 1;" in rendered

    role_map = _block(rendered, "map $ssl_client_s_dn $role")
    for role in PilotClientRole:
        assert f'"CN={role.value}" {role.name};' in role_map
    assert "default none;" in role_map

    policy = _block(rendered, 'map "$role:$request_method:$uri" $authorized')
    assert re.findall(r'"~\^(\w+):', policy) == [
        PilotClientRole.control.name,
        PilotClientRole.router.name,
        PilotClientRole.router.name,
        PilotClientRole.metrics.name,
    ]
    assert '"~^router:GET:/control/logs/" 1;' in policy
    assert "default 0;" in policy
    assert "/node-metrics/" not in rendered

    # The deny sits at server level, ahead of every location.
    server = rendered.split("server {", 1)[1]
    deny = server.index("if ($authorized = 0) {\n            return 403;")
    assert deny < server.index("location /")

    # Per-location IP allow-lists are still in place.
    for location in (
        "location /control/",
        "location = /replicas/org/model/v1/chat/completions",
    ):
        assert "allow 192.0.2.10/32;" in _block(rendered, location)


def test_control_requests_carry_nginx_request_id(manager: NginxManager) -> None:
    rendered = manager.render_config([])

    audit_format = rendered.split("log_format control_audit", 1)[1].split(";", 1)[0]
    assert '"request_id":"$request_id"' in audit_format
    # The control API sees only NGINX's own ID, never a caller-supplied one.
    control = _block(rendered, "location /control/")
    assert "proxy_set_header X-Request-ID $request_id;" in control


def _replica_request(**overrides: object) -> ReplicaStartRequest:
    fields: dict[str, object] = {
        "name": "m/replica/0",
        "deployment_name": "depl",
        "launch_spec": {
            "served_model_name": "m",
            "gpus_per_node": 1,
            "num_nodes": 1,
            "max_model_len": None,
            "env": {},
            "parameters": {},
            "serve_script_template": "true",
            "pre_stop_script_template": None,
            "post_stop_script_template": None,
            "max_startup_sec": 1,
            "max_unhealthy_sec": None,
            "pre_stop_timeout_sec": 1.0,
            "post_stop_timeout_sec": 1.0,
            "health_check": {"url": ""},
        },
        "gpu_indices": [],
        "supported_endpoints": ["/chat/completions"],
        "prometheus_metrics_path": "/metrics",
    }
    return ReplicaStartRequest.model_validate({**fields, **overrides})


def test_proxy_paths_come_from_model_endpoints_and_metrics_path() -> None:
    request = _replica_request(supported_endpoints=["/messages", "chat/completions/"])
    assert request.proxy_paths == ["/v1/messages", "/v1/chat/completions", "/metrics"]
    assert _replica_request(prometheus_metrics_path=None).proxy_paths == [
        "/v1/chat/completions"
    ]


def test_replica_exposes_only_its_declared_paths(manager: NginxManager) -> None:
    rendered = manager.render_config(
        [
            ReplicaUpstream("chat-only", "/tmp/a.sock", ("/v1/chat/completions",)),
            ReplicaUpstream(
                "multi",
                "/tmp/b.sock",
                ("/v1/chat/completions", "/v1/messages", "/metrics"),
            ),
        ]
    )
    # Every replica location is an exact match pinned to a full upstream path.
    assert re.findall(
        r"location (= \S+) \{\n(?:.*\n)*?\s*proxy_pass (http://replica_.*);", rendered
    ) == [
        (
            "= /replicas/chat-only/v1/chat/completions",
            "http://replica_1/v1/chat/completions",
        ),
        (
            "= /replicas/multi/v1/chat/completions",
            "http://replica_2/v1/chat/completions",
        ),
        ("= /replicas/multi/v1/messages", "http://replica_2/v1/messages"),
        ("= /replicas/multi/metrics", "http://replica_2/metrics"),
    ]
    assert re.search(r"location / \{\s+return 404;", rendered)


UNSAFE_PROXY_PATHS = [
    "",
    "/",
    "chat completions",
    "chat/../../control/status",
    "chat//completions",
    "chat;",
    "chat { return 200; }",
    "chat$uri",
    "ch\nat",
    "chat?x=1",
    "chat%2e",
]


@pytest.mark.parametrize("path", UNSAFE_PROXY_PATHS)
def test_render_config_refuses_unsafe_replica_path(
    manager: NginxManager, path: str
) -> None:
    with pytest.raises(ValueError):
        manager.render_config([ReplicaUpstream("m", "/tmp/m.sock", (f"/{path}",))])


@pytest.mark.parametrize("path", UNSAFE_PROXY_PATHS)
def test_replica_start_request_rejects_unsafe_endpoint(path: str) -> None:
    with pytest.raises(ValidationError) as exc_info:
        _replica_request(supported_endpoints=[path])
    assert ("supported_endpoints",) in [e["loc"] for e in exc_info.value.errors()]
    if path:  # an empty metrics path means "no metrics", like None
        with pytest.raises(ValidationError):
            _replica_request(prometheus_metrics_path=path)


def _monitor_proxy(
    config: PilotRuntimeConfig, addresses: tuple[str, ...]
) -> NodeMonitorProxy:
    config.node_monitor = NodeMonitorConfig(
        executable=Path("/unused/sampler"),
        sha256="0" * 64,
        interface="hsn0",
        port=20008,
    )
    config.num_nodes = len(addresses)
    return NodeMonitorProxy("a" * 32, addresses, addresses[0], 20008, "b" * 64)


@pytest.mark.parametrize("monitor", [False, True])
@pytest.mark.skipif(shutil.which("nginx") is None, reason="nginx not installed")
def test_rendered_config_passes_nginx_syntax_check(
    tmp_path: Path, monitor: bool
) -> None:
    # `nginx -t` binds each listen address, so it must be local.
    config = _runtime_config(tmp_path)
    proxy = _monitor_proxy(config, ("127.0.0.1", "192.0.2.2")) if monitor else None
    manager = NginxManager(config, tmp_path / "nginx", [])
    conf = manager.tmpdir / "check.conf"
    conf.write_text(
        manager.render_config(
            [ReplicaUpstream("m", "/tmp/m.sock", ("/v1/chat/completions", "/metrics"))],
            proxy,
        )
    )
    result = subprocess.run(
        [
            manager.pilot_config.nginx_path,
            "-t",
            "-e",
            f"{manager.tmpdir}/nginx-error.log",
            "-c",
            conf.as_posix(),
        ],
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


def test_monitor_route_preserves_pilot_tls_and_ip_policy(tmp_path: Path) -> None:
    config = _runtime_config(tmp_path)
    proxy = _monitor_proxy(config, ("192.0.2.1", "192.0.2.2"))
    manager = NginxManager(config, tmp_path / "nginx", ["192.0.2.1"])
    rendered = manager.render_config([], proxy)
    policy = rendered.split('map "$role:$request_method:$uri" $authorized', 1)[1].split(
        "upstream control_api", 1
    )[0]
    assert "^metrics:GET:/node-metrics/" in policy
    assert policy.index(":/control/node-metrics") < policy.index("^control:")
    assert policy.index(":/node-metrics(?:/|$)") < policy.index("^control:")
    route = _block(rendered, f"location = /node-metrics/{proxy.incarnation}/1/metrics")
    assert "allow 192.0.2.10/32;" in route
    assert "ssl_verify_client on;" in rendered
    assert "proxy_bind 192.0.2.1;" in route
    assert "proxy_pass http://192.0.2.2:20008/metrics;" in route
    assert "proxy_pass_request_headers off;" in route
    assert "proxy_pass_request_body off;" in route
    assert (manager.config_path.stat().st_mode & 0o777) == 0o600


def test_monitor_proxy_rejects_unverified_or_unsafe_route_inputs(
    tmp_path: Path,
) -> None:
    config = _runtime_config(tmp_path)
    proxy = _monitor_proxy(config, ("192.0.2.1", "192.0.2.2"))
    manager = NginxManager(config, tmp_path / "nginx", ["192.0.2.1"])
    for invalid in (
        replace(proxy, addresses=("192.0.2.1", "192.0.2.2; location /")),
        replace(proxy, addresses=("192.0.2.1", "192.0.2.1")),
        replace(proxy, addresses=("192.0.2.1", "0.0.0.0")),
        replace(proxy, head_ip="192.0.2.2"),
        replace(proxy, port=20005),
        replace(proxy, token="$http_authorization"),
    ):
        with pytest.raises(ValueError):
            manager.render_config([], invalid)


UNSAFE_REPLICA_NAMES = [
    "",
    "m/ { return 200; } location /x",
    "m;",
    "m}",
    "m m",
    "m\n",
    "m$uri",
    'm"',
    "m#",
    "m\\",
    "../m",
    "m/../../x",
    "m/./x",
    "/abs/m",
    "m/",
    "m//x",
    ".hidden",
    "-m",
]


@pytest.mark.parametrize("name", UNSAFE_REPLICA_NAMES)
def test_render_config_refuses_unsafe_replica_name(
    manager: NginxManager, name: str
) -> None:
    with pytest.raises(ValueError, match="unsafe replica name"):
        manager.render_config([ReplicaUpstream(name, "/tmp/m.sock", ("/metrics",))])


@pytest.mark.parametrize("name", UNSAFE_REPLICA_NAMES)
def test_replica_start_request_rejects_unsafe_name(name: str) -> None:
    with pytest.raises(ValidationError) as exc_info:
        ReplicaStartRequest.model_validate({"name": name})
    assert ("name",) in [e["loc"] for e in exc_info.value.errors()]


def test_runtime_config_requires_a_network_interface(tmp_path: Path) -> None:
    fields = _runtime_config(tmp_path).model_dump(exclude={"network_interfaces"})
    missing: dict[str, list[str]]
    for missing in ({}, {"network_interfaces": list[str]()}):
        with pytest.raises(ValidationError) as exc_info:
            PilotRuntimeConfig.model_validate({**fields, **missing})
        assert ("network_interfaces",) in [e["loc"] for e in exc_info.value.errors()]


def test_replica_start_request_accepts_generated_name() -> None:
    name = "meta-llama/Meta-Llama-3.1-8B_v2/replica/0a1b2c3d"
    with pytest.raises(ValidationError) as exc_info:
        ReplicaStartRequest.model_validate({"name": name})
    assert ("name",) not in [e["loc"] for e in exc_info.value.errors()]


def test_cert_expiry_check_accepts_cert_outliving_walltime() -> None:
    crt, _ = _self_signed(NOW + timedelta(minutes=61))
    check_server_cert_expiry(crt, walltime_min=60, now=NOW)


def test_cert_expiry_check_rejects_cert_expiring_before_walltime() -> None:
    crt, _ = _self_signed(NOW + timedelta(minutes=59))
    with pytest.raises(RuntimeError, match="expires at .* before the end"):
        check_server_cert_expiry(crt, walltime_min=60, now=NOW)


def test_prod_frontdoor_hides_version_and_sends_hsts() -> None:
    config = (
        Path(__file__).resolve().parents[1] / "deploy" / "nginx.prod.conf.example"
    ).read_text()
    # Ignore comments (including the explanation of header inheritance).
    public = re.split(r"(?m)^server \{", config)[1]
    public = re.sub(r"(?m)#.*$", "", public)
    preamble, locations = re.split(r"(?m)^\s*location\s+", public, maxsplit=1)
    assert "server_tokens off;" in preamble
    assert 'add_header Strict-Transport-Security "max-age=31536000" always;' in preamble
    # On the production nginx version any local add_header cancels inheritance.
    assert not re.search(r"(?m)^\s*add_header\s+", locations)


def test_prod_frontdoor_keeps_only_sophia_on_v1() -> None:
    config = (
        Path(__file__).resolve().parents[1] / "deploy" / "nginx.prod.conf.example"
    ).read_text()
    # nginx takes the first matching regex location, so the V1 carve-out must
    # come before the V2 catch-all for /resource_server/.
    v1 = config.index("location ~ ^/resource_server/(sophia/|list-endpoints/?$)")
    v2 = config.index("location ~ ^/(api|resource_server)/")
    assert v1 < v2
    assert "server 127.0.0.1:7000;" in _block(config, "upstream v1_gateway")
    legacy = _block(config, "location ~ ^/resource_server/(sophia/|list-endpoints/?$)")
    api = _block(config, "location ~ ^/(api|resource_server)/")
    assert "proxy_pass http://v1_gateway;" in legacy
    assert "proxy_pass http://app_server;" in api

    # The transition must not bypass API limits or change streaming behavior.
    def directives(block: str) -> list[str]:
        return [
            line.strip() for line in block.splitlines() if line.strip().endswith(";")
        ]

    assert directives(legacy) == directives(api.replace("app_server", "v1_gateway"))
    assert re.findall(r"proxy_pass http://v1_gateway;", config) == [
        "proxy_pass http://v1_gateway;"
    ]
    # Chat bodies stay in memory instead of a temp file per request.
    assert "client_body_buffer_size 1m;" in config


def test_prod_host_nginx_buffers_file_logs() -> None:
    deploy = Path(__file__).resolve().parents[1] / "deploy"
    for path in (deploy / "host" / "nginx.conf", deploy / "nginx.prod.conf.example"):
        for line in re.findall(
            r"(?m)^\s*access_log /var/log/nginx/.*;$", path.read_text()
        ):
            assert "buffer=64k flush=5s" in line, (path, line)
