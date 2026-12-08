import hashlib
import json
import os
import shlex
import socket
import time
from collections.abc import Callable
from pathlib import Path
from types import SimpleNamespace
from typing import cast

import httpx
import pytest
from prometheus_client.parser import text_string_to_metric_families
from pydantic import ValidationError

from first_common.schema.pilot import PilotJobStatus, PilotResources, PilotRuntimeConfig
from first_common.schema.types import NodeMonitorConfig, PalsDiscovery, SSHDiscovery
from first_pilot import node_monitor
from first_pilot.control_api import _PilotManager, app, get_manager
from first_pilot.host_commands import host_identity, node_monitor_command
from first_pilot.node_monitor import NodeMonitor


def _frame(
    host: str,
    seq: int = 1,
    metrics: str = "test_metric 1\n",
    *,
    part: int = 0,
    final: bool = True,
) -> str:
    return "FIRST_NODE_METRICS_V2 " + json.dumps(
        {"host": host, "seq": seq, "part": part, "final": final, "metrics": metrics}
    )


def _executable(path: Path, body: str) -> NodeMonitorConfig:
    content = ("#!/bin/sh\n" + body).encode()
    path.write_bytes(content)
    path.chmod(0o700)
    return NodeMonitorConfig(
        executable=path, sha256=hashlib.sha256(content).hexdigest()
    )


def _wait_until(predicate: Callable[[], object]) -> None:
    deadline = time.monotonic() + 4
    while not predicate():
        assert time.monotonic() < deadline, "sampler did not reach the expected state"
        time.sleep(0.01)


def test_disabled_status_stays_compatible() -> None:
    status = PilotJobStatus(resources=PilotResources(), replicas=[])
    assert "node_monitors" not in status.model_dump(mode="json")
    assert "node_monitor_incarnation" not in status.model_dump(mode="json")


def test_config_requires_absolute_canonical_shape_and_exact_sha() -> None:
    for path, pin in [
        ("bin/sampler", "a" * 64),
        ("/tmp/../bin/sampler", "a" * 64),
        ("/bin/sampler", "not-a-hash"),
    ]:
        with pytest.raises(ValidationError):
            NodeMonitorConfig(executable=Path(path), sha256=pin)
    with pytest.raises(ValidationError):
        NodeMonitorConfig.model_validate(
            {"executable": "/bin/sampler", "sha256": "a" * 64, "args": ["--test"]}
        )


def test_job_monitor_override_roundtrips_and_explicit_null_disables(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # JSON is a YAML subset. A previously staged YAML default must not
    # re-enable the monitor when the cluster emits an explicit null.
    initial = NodeMonitorConfig(executable=Path("/old/exporter"), sha256="a" * 64)
    replacement = NodeMonitorConfig(executable=Path("/new/exporter"), sha256="b" * 64)
    staged = tmp_path / "pilot.yaml"
    staged.write_text(
        json.dumps(
            {
                "ca_crt": "unused",
                "server_crt": "unused",
                "server_key": "unused",
                "external_port": 9443,
                "nginx_path": "/usr/bin/nginx",
                "ip_allowlist": ["127.0.0.1/32"],
                "workdir": str(tmp_path),
                "node_file_env": "PBS_NODEFILE",
                "node_monitor": initial.model_dump(mode="json"),
                "queue": "worker",
                "account": "example",
                "num_nodes": 1,
                "gpus_per_node": 1,
                "job_name": "test-pilot",
                "cluster": "test",
                "walltime_min": 60,
                "network_interfaces": ["lo"],
            }
        )
    )
    monkeypatch.setenv("PILOT_CONFIG_FILE", str(staged))
    monkeypatch.setenv("PILOT_NODE_MONITOR", replacement.model_dump_json())
    assert PilotRuntimeConfig.load().node_monitor == replacement
    monkeypatch.setenv("PILOT_NODE_MONITOR", "null")
    assert PilotRuntimeConfig.load().node_monitor is None


@pytest.mark.parametrize("exists", [True, False], ids=["wrong-pin", "missing-file"])
def test_failed_executable_check_is_diagnostic_only(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, exists: bool
) -> None:
    target = tmp_path / "sampler"
    proof = tmp_path / "unexpected-run"
    if exists:
        _executable(target, f"touch {shlex.quote(str(proof))}\n")
    config = NodeMonitorConfig(executable=target, sha256="a" * 64)
    monitor = NodeMonitor(config, [socket.gethostname()], SSHDiscovery())
    monitor.start()
    try:
        _wait_until(lambda: "Optional node monitor" in caplog.text)
        assert monitor.status()[0].observed_at is None
        assert monitor.metrics(0) is None
        assert not proof.exists()
    finally:
        monitor.stop()


def test_publication_path_rejects_setid_and_links(tmp_path: Path) -> None:
    config = _executable(tmp_path / "sampler", "exit 0\n")
    config.executable.chmod(0o4700)
    with pytest.raises(ValueError, match="permissions"):
        node_monitor._verify_executable(config)
    config.executable.chmod(0o700)
    link = tmp_path / "alias"
    link.symlink_to(config.executable)
    with pytest.raises(ValueError, match="noncanonical"):
        node_monitor._verify_executable(config.model_copy(update={"executable": link}))


def test_local_sampler_stream_and_owned_stop(tmp_path: Path) -> None:
    local_host = host_identity(socket.gethostname())
    pid_file = tmp_path / "sampler-pid"
    config = _executable(
        tmp_path / "sampler",
        f'test "$1" = --stream || exit 9\n'
        f"echo $$ > {shlex.quote(str(pid_file))}\n"
        f"printf '%s\\n' {shlex.quote(_frame(local_host))}\n"
        "exec /bin/sleep 60\n",
    )
    monitor = NodeMonitor(config, [local_host], SSHDiscovery())
    monitor.start()
    try:
        _wait_until(lambda: monitor.metrics(0) is not None)
        assert monitor.metrics(0) == "test_metric 1\n"
        assert monitor.status()[0].hostname == local_host
        assert monitor.status()[0].observed_at is not None
        pid = int(pid_file.read_text())
        assert os.getpgid(pid) == pid
    finally:
        monitor.stop()
    assert monitor.metrics(0) is None and monitor.status()[0].observed_at is None
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)
    monitor.stop()  # A duplicate stop is a no-op.


def test_partial_pals_start_keeps_valid_rank_and_rejects_misdirected_frames(
    tmp_path: Path,
) -> None:
    config = _executable(tmp_path / "sampler", "exit 0\n")
    good = "node-a.site 0: " + _frame("node-a", seq=3)
    old = "node-a.site 0: " + _frame("node-a", seq=2, metrics="bad_replay 1\n")
    wrong = "node-a.site 1: " + _frame("node-b")
    huge = "node-b.site 1: " + _frame("node-b", metrics="x" * 16384 + "\n")
    late = "node-c.site 2: " + _frame("node-c", metrics="after_big_frame 1\n")
    fake_launcher = _executable(
        tmp_path / "pals",
        f"printf '%s\\n' {' '.join(map(shlex.quote, (wrong, huge, good, old, late)))}\n"
        "exec /bin/sleep 60\n",
    ).executable
    discovery = PalsDiscovery(launcher_path=fake_launcher)
    hosts = ["node-a.site", "node-b.site", "node-c.site"]
    command, labelled = node_monitor_command(config.executable, hosts, discovery)
    assert labelled and command.count("--no-abort-on-failure") == 1
    assert command[command.index("--timeout") + 1] == "0"
    assert command[command.index("--ppn") + 1] == "1"
    assert command[-2:] == [str(config.executable), "--stream"]
    monitor = NodeMonitor(config, hosts, discovery)
    monitor.start()
    try:
        _wait_until(lambda: monitor.metrics(2) is not None)
        assert [monitor.metrics(rank) for rank in range(3)] == [
            "test_metric 1\n",
            None,
            "after_big_frame 1\n",
        ]
        assert [node.observed_at is not None for node in monitor.status()] == [
            True,
            False,
            True,
        ]
    finally:
        monitor.stop()


@pytest.mark.parametrize(
    "fields",
    [
        b'"seq":1,"seq":2,"part":0,"final":true,"metrics":"a 1\\n"',
        b'"seq":true,"part":0,"final":true,"metrics":"a 1\\n"',
        b'"seq":1,"part":true,"final":false,"metrics":"a 1\\n"',
        b'"seq":1,"part":128,"final":false,"metrics":"a 1\\n"',
        b'"seq":1,"part":0,"final":1,"metrics":"a 1\\n"',
        b'"seq":1,"part":0,"final":true,"metrics":"\\ud800\\n"',
        b'"seq":1,"part":0,"final":true,"metrics":"a 1\\n","url":"x"',
    ],
)
def test_stream_rejects_malformed_frames(fields: bytes) -> None:
    frame = b'FIRST_NODE_METRICS_V2 {"host":"node",' + fields + b"}"
    assert node_monitor._parse_chunk(frame, ("node",), labelled=False) is None


def test_pals_long_record_regression_and_atomic_reassembly(tmp_path: Path) -> None:
    config = _executable(tmp_path / "sampler", "exit 0\n")
    monitor = NodeMonitor(config, ["node.site", "peer.site"], SSHDiscovery())
    label = "node.site 0: "
    chunks = [
        "".join(f'test_metric{{index="{i}"}} 1\n' for i in range(start, start + 12))
        for start in range(0, 240, 12)
    ]
    expected = "".join(chunks)
    # Dev PALS injected an extra FQDN/rank tag mid-record, inside the JSON
    # string. The JSON still parsed, but its metric exposition was corrupted.
    old = "FIRST_NODE_METRICS_V1 " + json.dumps(
        {"host": "node", "seq": 1, "metrics": expected}
    )
    split = old.index("} 1", 4090) + 2
    corrupted = old[:split] + label + old[split:]
    old_body = json.loads(corrupted.split(" ", 1)[1])["metrics"]
    assert label in old_body
    with pytest.raises(ValueError):
        list(text_string_to_metric_families(old_body))
    monitor._accept((label + corrupted).encode(), labelled=True)
    assert monitor.metrics(0) is None

    for part, chunk in enumerate(chunks):
        final = part == len(chunks) - 1
        frame = label + _frame("node", 2, chunk, part=part, final=final)
        monitor._accept(frame.encode(), labelled=True)
        if part == 0:
            monitor._accept(("peer.site 1: " + _frame("peer")).encode(), labelled=True)
        if not final:
            assert monitor.metrics(0) is None
    actual = monitor.metrics(0)
    assert actual == expected
    families = list(text_string_to_metric_families(actual))
    assert sum(len(family.samples) for family in families) == 240
    assert monitor.metrics(1) == "test_metric 1\n"


def test_invalid_sequence_cannot_refresh_sample_or_mix_parts(tmp_path: Path) -> None:
    monitor = NodeMonitor(
        _executable(tmp_path / "sampler", "exit 0\n"), ["node"], SSHDiscovery()
    )

    def accept(seq: int, part: int, final: bool) -> None:
        monitor._accept(
            _frame(
                "node", seq, f"test_metric {seq}\n", part=part, final=final
            ).encode(),
            labelled=False,
        )

    accept(1, 0, True)
    seen = monitor.status()[0].observed_at
    accept(2, 0, False)
    accept(2, 2, True)  # Gap invalidates seq 2.
    accept(2, 1, True)
    accept(3, 1, True)  # Start out of order; cannot reopen seq 3.
    accept(3, 0, True)
    accept(4, 0, False)
    accept(4, 0, False)  # Duplicate invalidates seq 4.
    accept(4, 1, True)
    accept(5, 0, False)  # An abandoned sample does not affect seq 6.
    assert monitor.metrics(0) == "test_metric 1\n"
    assert monitor.status()[0].observed_at == seen
    accept(6, 0, False)
    accept(5, 1, True)
    accept(6, 1, True)
    assert monitor.metrics(0) == "test_metric 6\ntest_metric 6\n"
    accept(6, 0, True)
    assert monitor.metrics(0) == "test_metric 6\ntest_metric 6\n"


def test_record_and_total_sample_caps(tmp_path: Path) -> None:
    monitor = NodeMonitor(
        _executable(tmp_path / "sampler", "exit 0\n"), ["node"], SSHDiscovery()
    )
    # JSON-escaped size, not just decoded bytes, limits each record.
    too_many_escapes = _frame("node", metrics='"' * 256 + "\n")
    assert (
        node_monitor._parse_chunk(too_many_escapes.encode(), ("node",), labelled=False)
        is None
    )
    for part in range(33):
        # 32 x 512 decoded bytes fit; the final chunk goes over the sample cap.
        metrics = "x" * 512 if part < 32 else "test_metric 1\n"
        monitor._accept(
            _frame("node", metrics=metrics, part=part, final=part == 32).encode(),
            labelled=False,
        )
    assert monitor.metrics(0) is None
    monitor._accept(_frame("node", 2).encode(), labelled=False)
    assert monitor.metrics(0) == "test_metric 1\n"


async def test_cached_route_and_incarnation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = _executable(tmp_path / "sampler", "exit 0\n")
    monitor = NodeMonitor(config, ["node"], SSHDiscovery())
    holder = SimpleNamespace(node_monitor=monitor)
    app.dependency_overrides[get_manager] = lambda: cast(_PilotManager, holder)
    transport = httpx.ASGITransport(app=app)
    try:
        async with httpx.AsyncClient(
            transport=transport, base_url="http://pilot"
        ) as cli:
            prefix = f"/node-metrics/{monitor.incarnation}"
            assert (await cli.get(f"{prefix}/1/metrics")).status_code == 404
            assert (await cli.get(f"{prefix}/0/metrics")).status_code == 503
            monitor._accept(_frame("node").encode(), labelled=False)
            result = await cli.get(f"{prefix}/0/metrics")
            assert result.status_code == 200 and result.text == "test_metric 1\n"
            assert (
                result.headers["content-type"]
                == "text/plain; version=0.0.4; charset=utf-8"
            )
            other = "0" * 32 if monitor.incarnation != "0" * 32 else "1" * 32
            assert (
                await cli.get(f"/node-metrics/{other}/0/metrics")
            ).status_code == 404
            monkeypatch.setattr(node_monitor, "NODE_MONITOR_FRESH_SEC", 0)
            assert (await cli.get(f"{prefix}/0/metrics")).status_code == 503
            assert monitor.status()[0].observed_at is None
            holder.node_monitor = None
            assert (await cli.get(f"{prefix}/0/metrics")).status_code == 404
    finally:
        del app.dependency_overrides[get_manager]
