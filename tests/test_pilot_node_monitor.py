import hashlib
import json
import os
import re
import shlex
import socket
import stat
import sys
import threading
import time
from collections.abc import Callable
from pathlib import Path

import pytest
from pydantic import ValidationError

from first_common.schema.pilot import PilotRuntimeConfig
from first_common.schema.types import NodeMonitorConfig, PalsDiscovery, SSHDiscovery
from first_pilot import host_commands, node_monitor
from first_pilot.host_commands import node_monitor_command
from first_pilot.node_monitor import NodeMonitor
from tests.fixtures.pki import loopback_interface


def _executable(path: Path, body: str) -> NodeMonitorConfig:
    content = ("#!/bin/sh\n" + body).encode()
    path.write_bytes(content)
    path.chmod(0o700)
    return NodeMonitorConfig(
        executable=path,
        sha256=hashlib.sha256(content).hexdigest(),
        port=20008,
        interface=loopback_interface(),
    )


def _wait_until(predicate: Callable[[], object]) -> None:
    deadline = time.monotonic() + 4
    while not predicate():
        assert time.monotonic() < deadline, "exporter did not reach expected state"
        time.sleep(0.01)


@pytest.mark.parametrize(
    "invalid",
    [
        {"executable": "bin/exporter"},
        {"executable": "/tmp/../bin/exporter"},
        {"sha256": "not-a-hash"},
        {"port": 1023},
        {"port": 65536},
        {"interface": "--hsn"},
        {"interface": "e" * 16},
        {"interface": "hßn"},
        {"interface": "hsn0\n"},
        {"args": ["--any"]},
    ],
)
def test_config_validates_the_fixed_cli(invalid: dict[str, object]) -> None:
    config = {
        "executable": "/bin/exporter",
        "sha256": "a" * 64,
        "port": 20008,
        "interface": "hsn0",
    }
    with pytest.raises(ValidationError):
        NodeMonitorConfig.model_validate(config | invalid)


def test_job_monitor_override_roundtrips_and_explicit_null_disables(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # JSON is a YAML subset. A previously staged YAML default must not
    # re-enable the monitor when the cluster emits an explicit null.
    initial = NodeMonitorConfig(
        executable=Path("/old/exporter"), sha256="a" * 64, port=20008, interface="hsn0"
    )
    replacement = NodeMonitorConfig(
        executable=Path("/new/exporter"), sha256="b" * 64, port=20009, interface="lo"
    )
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
def test_failed_pin_is_diagnostic_only(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, exists: bool
) -> None:
    config = NodeMonitorConfig(
        executable=tmp_path / "exporter", sha256="a" * 64, port=20008, interface="lo"
    )
    proof = tmp_path / "unexpected-run"
    if exists:
        _executable(config.executable, f"touch {shlex.quote(str(proof))}\n")
    routes: list[tuple[str, ...]] = []
    monitor = NodeMonitor(
        config,
        [socket.gethostname()],
        SSHDiscovery(),
        "127.0.0.1",
        tmp_path,
        lambda ips, _: routes.append(ips),
    )
    monitor.start()
    try:
        _wait_until(lambda: "could not verify exporter" in caplog.text)
    finally:
        monitor.stop()
    assert not proof.exists() and not routes


def test_publication_path_rejects_setid_and_links(tmp_path: Path) -> None:
    config = _executable(tmp_path / "exporter", "exit 0\n")
    config.executable.chmod(0o4700)
    with pytest.raises(ValueError, match="permissions"):
        node_monitor._verify_executable(config)
    config.executable.chmod(0o700)
    link = tmp_path / "alias"
    link.symlink_to(config.executable)
    with pytest.raises(ValueError, match="noncanonical"):
        node_monitor._verify_executable(config.model_copy(update={"executable": link}))


def test_local_exporter_private_token_and_owned_stop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pid_file, token_path_file = tmp_path / "pid", tmp_path / "token-path"
    access_log = tmp_path / "audit" / "this-pilot.access.log"
    monkeypatch.setenv("FIRST_PILOT_ACCESS_LOG", "/ignored/old.access.log")
    config = _executable(
        tmp_path / "exporter",
        f'test "$*" = "--interface {loopback_interface()} --port 20008 '
        '--head-ip 127.0.0.1 --token-file ${8}" || exit 9\n'
        f'printf "%s" "$8" > {shlex.quote(str(token_path_file))}\n'
        f"echo $$ > {shlex.quote(str(pid_file))}\n"
        "exec /bin/sleep 60\n",
    )
    routes: list[tuple[tuple[str, ...], str]] = []
    monitor = NodeMonitor(
        config,
        [socket.gethostname()],
        SSHDiscovery(),
        "127.0.0.1",
        tmp_path,
        lambda ips, token: routes.append((ips, token)),
        access_log_path=access_log,
    )
    monitor.start()
    try:
        # The shell creates pid_file before echo writes to it.
        _wait_until(lambda: routes and pid_file.exists() and pid_file.read_text())
        ((hosts, token),) = routes
        assert hosts == ("127.0.0.1",) and re.fullmatch(r"[a-f0-9]{64}", token)
        token_file = Path(token_path_file.read_text())
        assert token_file.parent.parent == tmp_path
        assert token_file.read_bytes() == token.encode()
        assert stat.S_IMODE(token_file.stat().st_mode) == 0o600
        assert stat.S_IMODE(token_file.parent.stat().st_mode) == 0o700
        pid = int(pid_file.read_text())
        assert os.getpgid(pid) == pid
        if sys.platform == "linux":  # /proc is Linux-only
            proc = Path("/proc") / str(pid)
            # Mid-execve, cmdline and environ read back empty: wait for the
            # shell's `exec /bin/sleep` to finish before inspecting them.
            _wait_until(
                lambda: (proc / "cmdline").read_bytes().startswith(b"/bin/sleep\0")
            )
            assert token.encode() not in (proc / "cmdline").read_bytes()
            environ = (proc / "environ").read_bytes().split(b"\0")
            assert all(token.encode() not in variable for variable in environ)
            assert [r for r in environ if r.startswith(b"FIRST_PILOT_ACCESS_LOG=")] == [
                f"FIRST_PILOT_ACCESS_LOG={access_log}".encode()
            ]
    finally:
        monitor.stop()
    assert not token_file.parent.exists()
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)
    monitor.start()
    monitor.stop()
    assert len(routes) == 1


def test_multinode_launcher_keeps_one_resident_rank_per_host(tmp_path: Path) -> None:
    config = _executable(tmp_path / "exporter", "exit 0\n")
    fake_pals = _executable(tmp_path / "pals", "exit 0\n").executable
    command = [
        str(config.executable),
        "--interface",
        "hsn0",
        "--port",
        "20008",
        "--head-ip",
        "10.0.0.1",
        "--token-file",
        "/private/token",
    ]
    hosts = ["node-a.site", "node-b.site"]
    path = tmp_path / "current-pilot.access.log"
    ran = node_monitor_command(
        command,
        hosts,
        PalsDiscovery(launcher_path=fake_pals),
        env={"FIRST_PILOT_ACCESS_LOG": str(path)},
    )
    assert ran[0] == str(fake_pals)
    assert "--no-abort-on-failure" in ran and "--genvnone" in ran
    assert "--label" not in ran
    assert ran[ran.index("--timeout") + 1] == "0"
    assert ran[ran.index("--ppn") + 1] == "1"
    assert ran[ran.index("-n") + 1] == "2"
    exported = ran.index("--genv")
    assert ran.index("--genvnone") < exported < ran.index(str(config.executable))
    assert ran[exported + 1] == f"FIRST_PILOT_ACCESS_LOG={path}"
    assert ran[-len(command) :] == command


@pytest.mark.parametrize(
    "ips",
    [
        {"head": "10.0.0.1", "peer": "10.0.0.1"},
        {"head": "10.0.0.3", "peer": "10.0.0.2"},
        {"head": "10.0.0.1", "peer": "127.0.0.2"},
        {"head": "10.0.0.1", "peer": "0.0.0.0"},
        {"head": "10.0.0.1", "peer": "ff02::1"},
        {"head": "10.0.0.1", "peer": "10.0.0.2\n10.0.0.3"},
    ],
)
def test_invalid_ip_inventory_is_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ips: dict[str, str]
) -> None:
    monkeypatch.setattr(socket, "gethostname", lambda: "head")
    monkeypatch.setattr(node_monitor, "run_on_hosts", lambda *_: ips)
    monitor = NodeMonitor(
        _executable(tmp_path / "exporter", "exit 0\n"),
        ["head", "peer"],
        PalsDiscovery(launcher_path=Path("/bin/pals")),
        "10.0.0.1",
        tmp_path,
        lambda *_: None,
    )
    with pytest.raises(ValueError):
        monitor._addresses()


def test_stop_during_bounded_address_probe_never_starts_exporter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    entered, resume = threading.Event(), threading.Event()
    host = socket.gethostname()

    def probe(*_: object) -> dict[str, str]:
        entered.set()
        assert resume.wait(4)
        return {host: "127.0.0.1"}

    monkeypatch.setattr(node_monitor, "run_on_hosts", probe)
    config = _executable(tmp_path / "exporter", "touch unexpected\n")
    monitor = NodeMonitor(
        config, [host], SSHDiscovery(), "127.0.0.1", tmp_path, lambda *_: None
    )
    processes: list[object] = []
    monkeypatch.setattr(monitor, "_serve", lambda *args: processes.append(args))
    monitor.start()
    stopper = threading.Thread(target=monitor.stop)
    try:
        assert entered.wait(4)
        stopper.start()
        _wait_until(monitor._stop.is_set)
    finally:
        resume.set()
        monitor.stop()
        stopper.join(timeout=4)
    assert not processes


def test_host_probe_keeps_the_virtual_environment_interpreter(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(socket, "gethostname", lambda: "head")
    venv_python = tmp_path / "python"
    venv_python.symlink_to(sys.executable)

    def fake_run(command: list[str], _: float) -> str:
        assert command[4] == str(venv_python)
        mark = re.search(r"FIRST_HOST_COMMAND_[0-9a-f]+", command[2])
        assert mark is not None
        return f"10.0.0.1\n\n{mark[0]}:head:0\n"

    monkeypatch.setattr(host_commands, "_run", fake_run)
    assert host_commands.run_on_hosts(
        [str(venv_python), "-IB", "-c", "pass"],
        ["head"],
        PalsDiscovery(launcher_path=Path("/not-used")),
    ) == {"head": "10.0.0.1"}
