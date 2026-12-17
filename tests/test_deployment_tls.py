import runpy
from pathlib import Path
from typing import Any

import pytest
import yaml

ROOT = Path(__file__).parents[1]


class _ComposeLoader(yaml.SafeLoader):
    """SafeLoader that reads Compose's merge tags (`!reset`, `!override`) as
    the plain value they wrap."""


def _construct_wrapped(loader: yaml.SafeLoader, node: yaml.Node) -> Any:
    if isinstance(node, yaml.SequenceNode):
        return loader.construct_sequence(node)
    if isinstance(node, yaml.MappingNode):
        return loader.construct_mapping(node)
    assert isinstance(node, yaml.ScalarNode)
    return loader.construct_scalar(node)


for _tag in ("!reset", "!override"):
    _ComposeLoader.add_constructor(_tag, _construct_wrapped)


def _config(*parts: str) -> Any:
    return yaml.load((ROOT.joinpath(*parts)).read_text(), Loader=_ComposeLoader)


def test_prod_redis_is_unreachable_from_outside_its_container() -> None:
    """Redis has no password: in prod, TCP listens on the container's own
    loopback (for the healthcheck) and nothing is published."""
    raw = (ROOT / "deploy" / "compose.prod.yaml").read_text()
    assert "ports: !reset []" in raw
    redis = _config("deploy", "compose.prod.yaml")["services"]["redis"]
    command = redis["command"]
    bind = command[command.index("--bind") + 1 : command.index("--protected-mode")]
    assert bind == ["127.0.0.1", "-::1"]
    assert command[command.index("--protected-mode") + 1] == "yes"
    # Everything else matches the base command (which prod replaces whole).
    base = _config("deploy", "compose.yaml")["services"]["redis"]["command"]
    i = command.index("--bind")
    assert command[:i] + command[i + 5 :] == base


def test_prometheus_serves_https_with_tls13_minimum() -> None:
    compose = _config("deploy", "compose.yaml")
    prometheus = compose["services"]["prometheus"]
    assert "--web.config.file=/etc/prometheus/web.yml" in prometheus["command"]
    assert "./prometheus-web.yml:/etc/prometheus/web.yml:ro" in prometheus["volumes"]

    web = _config("deploy", "prometheus-web.yml")
    assert web == {
        "tls_server_config": {
            "cert_file": "/run/secrets/prometheus_server.crt",
            "key_file": "/run/secrets/prometheus_server.key",
            "min_version": "TLS13",
        }
    }

    secrets = {secret["source"]: secret["target"] for secret in prometheus["secrets"]}
    assert secrets["prometheus_crt"] == "prometheus_server.crt"
    assert secrets["prometheus_key"] == "prometheus_server.key"
    assert compose["secrets"]["prometheus_crt"]["file"] == (
        "../pki/first-prometheus.crt"
    )
    assert compose["secrets"]["prometheus_key"]["file"] == (
        "../pki/first-prometheus.key"
    )


def test_prometheus_site_scrapes_live_in_fragments() -> None:
    prometheus = _config("deploy", "prometheus.yml")
    assert prometheus["scrape_config_files"] == ["/etc/prometheus/scrape.d/*.yml"]
    assert "pilot-node-tara" not in {
        job["job_name"] for job in prometheus["scrape_configs"]
    }
    fragments = sorted((ROOT / "deploy" / "prometheus-scrape.d").glob("*.yml"))
    assert [path.name for path in fragments if path.name != "minerva-compute.yml"] == [
        "minerva-login01-node.yml",
        "minerva-login03-node.yml",
        "tara-pilot-node.yml",
    ]
    tara = _config("deploy", "prometheus-scrape.d", "tara-pilot-node.yml")
    assert [job["job_name"] for job in tara["scrape_configs"]] == ["pilot-node-tara"]


@pytest.mark.parametrize("login", ["01", "02"])
def test_minerva_discovery_is_pinned_to_the_reviewed_service_origin(
    tmp_path: Path, login: str
) -> None:
    tool = runpy.run_path(str(ROOT / "scripts/minerva-monitoring.py"))
    origin = f"minerva-login-{login}.minerva.alcf.anl.gov"
    check = tool["check"]
    with pytest.raises(ValueError, match="missing"):
        check(tmp_path, None)
    with pytest.raises(ValueError, match="unreviewed"):
        check(tmp_path, "other.invalid")
    assert check(tmp_path, origin) == check(tmp_path, None) == origin
    with pytest.raises(FileExistsError):
        check(tmp_path, origin)
    path = tmp_path / "minerva-compute.yml"
    config = yaml.safe_load(path.read_text())
    path.write_text("scrape_configs: []")
    with pytest.raises(ValueError, match="unrecognized"):
        check(tmp_path, None)
    jobs = {job["job_name"]: job for job in config["scrape_configs"]}
    assert len(config["scrape_configs"]) == 2
    assert not jobs.keys() & {
        j["job_name"] for j in _config("deploy", "prometheus.yml")["scrape_configs"]
    }
    assert set(jobs) == {"minerva-vllm", "minerva-node"}
    assert jobs["minerva-node"]["relabel_configs"] == [
        {"source_labels": ["exporter_type"], "regex": "node", "action": "keep"},
        {"source_labels": ["node_class"], "regex": "login", "action": "drop"},
    ]
    assert jobs["minerva-vllm"]["relabel_configs"] == [
        {"source_labels": ["exporter_type"], "regex": "(|vllm)", "action": "keep"}
    ]
    for job in jobs.values():
        assert job["follow_redirects"] is False
        assert len(job["http_sd_configs"]) == 1
        discovery = job["http_sd_configs"][0]
        assert discovery["url"] == f"https://{origin}:9443/discovery/v1/prometheus"
        assert discovery["follow_redirects"] is False
        for tls in (discovery["tls_config"], job["tls_config"]):
            assert tls["server_name"] == origin
            assert tls["insecure_skip_verify"] is False
            assert tls["min_version"] == "TLS13"


def test_login03_metrics_is_fixed_and_independent_of_compute_discovery() -> None:
    jobs = _config("deploy", "prometheus-scrape.d", "minerva-login03-node.yml")[
        "scrape_configs"
    ]
    assert len(jobs) == 1
    job = jobs[0]
    assert job["job_name"] == "minerva-node-login03"
    assert job["follow_redirects"] is False
    assert "http_sd_configs" not in job
    assert "relabel_configs" not in job
    assert job["static_configs"] == [
        {
            "targets": ["minerva-login-02.minerva.alcf.anl.gov:9443"],
            "labels": {
                "exporter_type": "node",
                "node": "minerva-login-03",
                "node_class": "login",
                "instance": "minerva-login-03",
                "cluster": "minerva",
            },
        }
    ]
    assert job["metrics_path"] == "/nodes/minerva-login-03/system/metrics"
    tls = job["tls_config"]
    assert tls["server_name"] == "minerva-login-02.minerva.alcf.anl.gov"
    assert tls["insecure_skip_verify"] is False
    assert tls["min_version"] == "TLS13"


def test_login01_metrics_stays_fixed_and_failed_after_retirement() -> None:
    jobs = _config("deploy", "prometheus-scrape.d", "minerva-login01-node.yml")[
        "scrape_configs"
    ]
    assert len(jobs) == 1
    job = jobs[0]
    assert job["job_name"] == "minerva-node-login01"
    assert job["follow_redirects"] is False
    assert "http_sd_configs" not in job
    assert job["static_configs"] == [
        {
            "targets": ["minerva-login-01.minerva.alcf.anl.gov:9443"],
            "labels": {
                "exporter_type": "node",
                "node": "minerva-login-01",
                "node_class": "login",
                "instance": "minerva-login-01",
                "cluster": "minerva",
            },
        }
    ]
    assert job["metrics_path"] == "/nodes/minerva-login-01/system/metrics"
    tls = job["tls_config"]
    assert tls["server_name"] == "minerva-login-01.minerva.alcf.anl.gov"
    assert tls["insecure_skip_verify"] is False
    assert tls["min_version"] == "TLS13"


OVERLAYS = [
    "compose.yaml",
    "compose.dev.yaml",
    "compose.prod.yaml",
    "compose.analytics.yaml",
    "compose.dev-analytics.yaml",
    "compose.tunnel.yaml",
    "compose.v1-logs.yaml",
]


def test_prometheus_publishes_on_loopback_only() -> None:
    """Prometheus runs with the admin API, so nothing but loopback reaches it."""
    for name in OVERLAYS:
        service = (_config("deploy", name).get("services") or {}).get("prometheus")
        for port in (service or {}).get("ports", []):
            assert port.startswith("127.0.0.1:"), (name, port)


def test_minerva_login_gateways_bypass_socks_for_inference_workers() -> None:
    gateway = _config("deploy", "compose.tunnel.yaml")["services"]["inference-gateway"]
    environment = dict(entry.split("=", 1) for entry in gateway["environment"])
    assert environment["ALL_PROXY"] == "socks5h://tunnel:1080"
    assert environment["NO_PROXY"].split(",") == [
        "localhost",
        "127.0.0.1",
        "controller-manager",
        "inference-gateway",
        "livetest-chaos",
        "minerva-login-01.minerva.alcf.anl.gov",
        "minerva-login-02.minerva.alcf.anl.gov",
        "10.124.128.0/21",
        "10.124.160.0/21",
    ]


def test_analytics_proxy_allowlists_reads() -> None:
    conf = (ROOT / "deploy" / "prometheus-analytics-proxy.conf").read_text()
    assert "proxy_ssl_verify on;" in conf
    assert "location / {\n            return 403;" in conf
    assert "admin" not in conf.split("location ~")[1].split("{")[0]

    analytics = _config("deploy", "compose.analytics.yaml")
    proxy = analytics["services"]["prometheus-analytics-proxy"]
    assert proxy["read_only"] is True
    assert proxy["cap_drop"] == ["ALL"]
    for name in ("compose.prod.yaml", "compose.dev-analytics.yaml"):
        services = _config("deploy", name)["services"]
        assert services["prometheus-analytics-proxy"]["ports"], name
