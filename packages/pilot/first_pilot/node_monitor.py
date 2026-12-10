"""Optional allocation-local HTTP exporters."""

import hashlib
import logging
import os
import secrets
import socket
import stat
import subprocess
import sys
import threading
import uuid
from collections.abc import Callable
from ipaddress import IPv4Address
from pathlib import Path
from tempfile import TemporaryDirectory

from first_common.schema.types import GpuDiscovery, NodeMonitorConfig, SSHDiscovery

from .host_commands import host_matches, node_monitor_command, run_on_hosts
from .replica import _ManagedGroup

logger = logging.getLogger(__name__)
_EXECUTABLE_LIMIT = 64 * 1024 * 1024


def _verify_executable(config: NodeMonitorConfig) -> None:
    """Check the immutable, exact configured executable without following links."""
    path = config.executable
    if path.resolve(strict=True) != path:
        raise ValueError("noncanonical exporter path")
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid not in (0, os.geteuid())
            or info.st_mode & (0o022 | stat.S_ISUID | stat.S_ISGID)
            or not 0 < info.st_size <= _EXECUTABLE_LIMIT
            or not os.access(path, os.X_OK)
        ):
            raise ValueError("unexpected exporter file type, size, or permissions")
        digest = hashlib.sha256()
        remaining = info.st_size
        while remaining:
            body = stream.read(min(remaining, 1024 * 1024))
            if not body:
                raise ValueError("exporter shortened while checking pin")
            digest.update(body)
            remaining -= len(body)
        current = path.stat(follow_symlinks=False)
        if (
            digest.hexdigest() != config.sha256
            or not os.path.samestat(info, current)
            or (info.st_size, info.st_ctime_ns)
            != (current.st_size, current.st_ctime_ns)
        ):
            raise ValueError("exporter does not match the configured pin")


class NodeMonitor:
    """Start the configured exporter after pilot readiness, without blocking it."""

    def __init__(
        self,
        config: NodeMonitorConfig,
        hosts: list[str],
        discovery: GpuDiscovery,
        head_ip: str | None,
        workdir: Path,
        on_routes: Callable[[tuple[str, ...], str], None],
        *,
        access_log_path: Path | None = None,
    ) -> None:
        self.config, self.hosts, self.discovery = config, hosts.copy(), discovery
        self.head_ip, self.workdir, self.on_routes = head_ip, workdir, on_routes
        # Only the pilot-supplied exact path, never an inherited value or glob.
        self._exporter_env = (
            {"FIRST_PILOT_ACCESS_LOG": str(access_log_path.absolute())}
            if access_log_path is not None
            else {}
        )
        self.incarnation = uuid.uuid4().hex
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        if self._thread is not None or self._stop.is_set():
            return
        thread = threading.Thread(target=self._run, name="node-monitor", daemon=True)
        try:
            thread.start()
        except RuntimeError:
            self._stop.set()
            logger.warning("Optional node monitor: could not start worker")
        else:
            self._thread = thread

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=4)
            if self._thread.is_alive():
                logger.warning("Optional node monitor: worker did not stop in budget")

    def _addresses(self) -> tuple[str, ...]:
        head = [
            i
            for i, host in enumerate(self.hosts)
            if host_matches(socket.gethostname(), host)
        ]
        multi = len(self.hosts) > 1
        if (
            self.head_ip is None
            or len(head) != 1
            or (multi and isinstance(self.discovery, SSHDiscovery))
        ):
            raise ValueError("unsupported exporter host or launcher")
        # The checked launcher binds the single IPv4 result to the physical host.
        observed = run_on_hosts(
            [
                sys.executable,
                "-IB",
                "-c",
                "import sys; from first_pilot.host_commands import resolve_interface_ips; "
                "print(resolve_interface_ips([sys.argv[1]])[0])",
                self.config.interface,
            ],
            self.hosts,
            self.discovery,
        )
        addresses = tuple(IPv4Address(observed[host]) for host in self.hosts)
        if (
            len(set(addresses)) != len(addresses)
            or addresses[head[0]] != IPv4Address(self.head_ip)
            or any(
                ip.is_unspecified
                or ip.is_multicast
                or ip.is_reserved
                or (multi and ip.is_loopback)
                for ip in addresses
            )
        ):
            raise ValueError("invalid exporter address inventory")
        return tuple(map(str, addresses))

    def _run(self) -> None:
        phase = "verify exporter"
        try:
            if self._stop.is_set():
                return
            _verify_executable(self.config)
            phase = "resolve allocation addresses"
            addresses = self._addresses()
            if self._stop.is_set():
                return
            assert self.head_ip is not None
            phase = "start exporter"
            with TemporaryDirectory(
                prefix="first-node-monitor-", dir=self.workdir.absolute()
            ) as directory:
                Path(directory).chmod(0o700)  # Do not retain inherited setgid.
                token = secrets.token_hex(32)
                token_file = Path(directory) / "token"
                fd = os.open(
                    token_file,
                    os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC,
                    0o600,
                )
                with os.fdopen(fd, "w", encoding="ascii") as stream:
                    os.fchmod(stream.fileno(), 0o600)
                    stream.write(token)
                command = node_monitor_command(
                    [
                        str(self.config.executable),
                        "--interface",
                        self.config.interface,
                        "--port",
                        str(self.config.port),
                        "--head-ip",
                        self.head_ip,
                        "--token-file",
                        str(token_file),
                    ],
                    self.hosts,
                    self.discovery,
                    env=self._exporter_env,
                )
                self._serve(command, addresses, token)
        except Exception:
            # Never log command output, paths, or callback parameters.
            logger.warning("Optional node monitor: could not %s", phase)

    def _serve(
        self, command: list[str], addresses: tuple[str, ...], token: str
    ) -> None:
        env = {"PATH": "/usr/bin:/bin", "LC_ALL": "C"}
        if len(self.hosts) > 1:
            # --genvnone keeps launcher bootstrap settings out of the ranks;
            # the command carries only our explicit exporter metadata.
            env.update(
                (k, v)
                for k, v in os.environ.items()
                if k.startswith(("PBS_", "PALS_", "PMI_", "PMIX_", "SLINGSHOT_"))
                or k in {"HOME", "LOGNAME", "TMPDIR", "USER"}
            )
        else:
            env.update(self._exporter_env)
        if self._stop.is_set():
            return
        child = subprocess.Popen(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
            env=env,
        )
        group = _ManagedGroup(
            child,
            label="Optional node monitor",
            term_grace=1,
            kill_grace=1,
            poll_interval=0.05,
        )
        try:
            if not self._stop.is_set():
                self.on_routes(addresses, token)
            while not self._stop.wait(0.25):
                if child.poll() is not None:
                    logger.warning("Optional node monitor: exporter launcher exited")
                    break
        finally:
            group.ensure_absent()
