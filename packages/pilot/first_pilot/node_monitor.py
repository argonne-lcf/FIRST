"""Optional, one-way allocation monitoring. Scrapes never contact sampler ranks."""

import hashlib
import json
import logging
import os
import select
import signal
import stat
import subprocess
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone

from first_common.schema.pilot import NODE_MONITOR_FRESH_SEC, NodeMonitorStatus
from first_common.schema.types import GpuDiscovery, NodeMonitorConfig

from .host_commands import (
    host_identity,
    host_matches,
    node_monitor_command,
    parse_pals_line,
)

logger = logging.getLogger(__name__)

_PREFIX = "FIRST_NODE_METRICS_V2 "
# PALS can inject continuation labels into long stdout records, even with
# line buffering. The escaped text and fixed-size envelope fit in one record.
_CHUNK_LIMIT = 512
_RECORD_LIMIT = _CHUNK_LIMIT + 256
_SAMPLE_LIMIT = 16 * 1024
_PART_LIMIT = 128
_LABEL_LIMIT = 512
_EXECUTABLE_LIMIT = 64 * 1024 * 1024


@dataclass(frozen=True)
class _Sample:
    metrics: str
    received: float
    observed_at: datetime


@dataclass(frozen=True)
class _Chunk:
    rank: int
    seq: int
    part: int
    final: bool
    metrics: str
    size: int


@dataclass
class _Partial:
    started: float
    parts: list[str]
    size: int = 0


def _verify_executable(config: NodeMonitorConfig) -> None:
    """Check the immutable, exact configured executable without following links."""
    path = config.executable
    if path.resolve(strict=True) != path:
        raise ValueError("noncanonical sampler path")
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
            raise ValueError("unexpected sampler file type, size, or permissions")
        digest = hashlib.sha256()
        remaining = info.st_size
        while remaining:
            body = stream.read(min(remaining, 1024 * 1024))
            if not body:
                raise ValueError("sampler shortened while checking pin")
            digest.update(body)
            remaining -= len(body)
        current = path.stat(follow_symlinks=False)
        if (
            digest.hexdigest() != config.sha256
            or not os.path.samestat(info, current)
            or (info.st_size, info.st_ctime_ns)
            != (current.st_size, current.st_ctime_ns)
        ):
            raise ValueError("sampler does not match the configured pin")


def _no_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate field")
        result[key] = value
    return result


def _parse_chunk(
    raw: bytes, hosts: tuple[str, ...], *, labelled: bool
) -> _Chunk | None:
    try:
        line = raw.decode("utf-8")
        rank = 0
        if labelled:
            tag = parse_pals_line(line)
            if tag is None:
                return None
            host, rank, line = tag
            if not 0 <= rank < len(hosts) or not host_matches(host, hosts[rank]):
                return None
        if not line.startswith(_PREFIX) or len(line.encode()) + 1 > _RECORD_LIMIT:
            return None
        obj = json.loads(line[len(_PREFIX) :], object_pairs_hook=_no_duplicate_keys)
        if not isinstance(obj, dict) or set(obj) != {
            "host",
            "seq",
            "part",
            "final",
            "metrics",
        }:
            return None
        host, seq = obj["host"], obj["seq"]
        part, final, metrics = obj["part"], obj["final"], obj["metrics"]
        if (
            not isinstance(host, str)
            or host != host_identity(hosts[rank])
            or type(seq) is not int
            or not 0 < seq < 2**63
            or type(part) is not int
            or not 0 <= part < _PART_LIMIT
            or type(final) is not bool
            or not isinstance(metrics, str)
            or not metrics
            or (final and not metrics.endswith("\n"))
            or "\0" in metrics
            or "\r" in metrics
        ):
            return None
        # JSON escapes can otherwise produce a lone surrogate despite valid UTF-8
        # transport. Verify it is safe to return as a Prometheus response body.
        size = len(metrics.encode("utf-8"))
        if (
            len(json.dumps(metrics, ensure_ascii=False).encode("utf-8")) - 2
            > _CHUNK_LIMIT
        ):
            return None
    except (ValueError, RecursionError):
        return None
    return _Chunk(rank, seq, part, final, metrics, size)


def _launcher_environment(labelled: bool) -> dict[str, str]:
    env = {"PATH": "/usr/bin:/bin", "LC_ALL": "C"}
    if labelled:
        # PALS owns the existing scheduler/HSN bootstrap. --genvnone keeps
        # those launcher credentials and settings out of the sampler ranks.
        env.update(
            (name, value)
            for name, value in os.environ.items()
            if name.startswith(("PBS_", "PALS_", "PMI_", "PMIX_", "SLINGSHOT_"))
            or name in {"HOME", "LOGNAME", "TMPDIR", "USER"}
        )
    return env


class NodeMonitor:
    """Own one optional local sampler or PALS application for this pilot."""

    def __init__(
        self, config: NodeMonitorConfig, hosts: list[str], discovery: GpuDiscovery
    ) -> None:
        self.config = config
        self.hosts = tuple(hosts)
        self.discovery = discovery
        self.incarnation = uuid.uuid4().hex
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._samples: dict[int, _Sample] = {}
        # Only the stream reader touches these. Keep at most one incomplete
        # sample per rank and never restart a rejected or published sequence.
        self._seen_seq: dict[int, int] = {}
        self._partial: dict[int, _Partial] = {}
        self._warned: set[str] = set()

    def start(self) -> None:
        if self._thread is not None or self._stop.is_set():
            return
        worker = threading.Thread(target=self._run, name="node-monitor", daemon=True)
        try:
            worker.start()
            self._thread = worker
        except RuntimeError:
            self._warn("worker could not start")

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=4)
            if self._thread.is_alive():
                self._warn("worker did not stop in the shutdown budget")

    def _warn(self, message: str) -> None:
        with self._lock:
            if message in self._warned:
                return
            self._warned.add(message)
        logger.warning("Optional node monitor: %s", message)

    def _run(self) -> None:
        try:
            _verify_executable(self.config)
        except FileNotFoundError:
            self._warn("sampler publication is missing")
            return
        except (OSError, RuntimeError, ValueError):
            self._warn("sampler publication could not be verified")
            return
        child: subprocess.Popen[bytes] | None = None
        try:
            command, labelled = node_monitor_command(
                self.config.executable, list(self.hosts), self.discovery
            )
            if self._stop.is_set():
                return
            child = subprocess.Popen(
                command,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
                env=_launcher_environment(labelled),
            )
            assert child.stdout is not None
            if not self._stop.is_set():
                self._read(child.stdout.fileno(), labelled=labelled)
            if not self._stop.is_set():
                self._warn("sampler stream closed")
        except (OSError, RuntimeError, ValueError):
            self._warn("sampler could not start or stream could not be read")
        finally:
            self._partial.clear()
            with self._lock:
                self._samples.clear()
            if child is not None:
                self._stop_child(child)
                if child.stdout is not None:
                    child.stdout.close()

    def _stop_child(self, child: subprocess.Popen[bytes]) -> None:
        if child.poll() is not None:
            return
        for sig in (signal.SIGTERM, signal.SIGKILL):
            try:
                os.killpg(child.pid, sig)
            except ProcessLookupError:
                pass
            except OSError:
                self._warn("could not signal owned sampler launcher")
            try:
                child.wait(timeout=1)
                return
            except subprocess.TimeoutExpired:
                continue
        self._warn("owned sampler launcher did not exit within its stop budget")

    def _read(self, fd: int, *, labelled: bool) -> None:
        budget = _RECORD_LIMIT + (_LABEL_LIMIT if labelled else 0)
        next_health_check = time.monotonic() + NODE_MONITOR_FRESH_SEC
        pending = bytearray()
        discarding = False
        while not self._stop.is_set():
            now = time.monotonic()
            if now >= next_health_check:
                next_health_check = now + 5
                if any(node.observed_at is None for node in self.status()):
                    self._warn("one or more allocated ranks lack a fresh sample")
            if not select.select([fd], [], [], 0.25)[0]:
                continue
            chunk = os.read(fd, 4096)
            if not chunk:
                return
            parts = chunk.split(b"\n")
            for index, part in enumerate(parts):
                if not discarding:
                    if len(pending) + len(part) + 1 <= budget:
                        pending.extend(part)
                    else:
                        pending.clear()
                        discarding = True
                        self._warn("discarded an oversized sampler frame")
                if index == len(parts) - 1:
                    break
                if not discarding:
                    self._accept(bytes(pending), labelled=labelled)
                pending.clear()
                discarding = False

    def _accept(self, raw: bytes, *, labelled: bool) -> None:
        chunk = _parse_chunk(raw, self.hosts, labelled=labelled)
        if chunk is None:
            self._warn("discarded an invalid sampler frame")
            return
        rank, seq = chunk.rank, chunk.seq
        now = time.monotonic()
        seen = self._seen_seq.get(rank, 0)
        if seq < seen:
            return
        if seq > seen:
            self._seen_seq[rank] = seq
            self._partial.pop(rank, None)
            if chunk.part == 0:
                self._partial[rank] = _Partial(now, [])
        partial = self._partial.get(rank)
        if (
            partial is None
            or chunk.part != len(partial.parts)
            or partial.size + chunk.size > _SAMPLE_LIMIT
            or now - partial.started >= NODE_MONITOR_FRESH_SEC
        ):
            self._partial.pop(rank, None)
            self._warn("discarded a broken sampler sequence")
            return
        partial.parts.append(chunk.metrics)
        partial.size += chunk.size
        if not chunk.final:
            return
        del self._partial[rank]
        sample = _Sample("".join(partial.parts), now, datetime.now(timezone.utc))
        with self._lock:
            self._samples[rank] = sample

    def _fresh_sample(self, rank: int, now: float) -> _Sample | None:
        sample = self._samples.get(rank)
        if (
            not self._stop.is_set()
            and sample
            and now - sample.received < NODE_MONITOR_FRESH_SEC
        ):
            return sample
        return None

    def metrics(self, rank: int) -> str | None:
        with self._lock:
            sample = self._fresh_sample(rank, time.monotonic())
            return sample.metrics if sample is not None else None

    def status(self) -> list[NodeMonitorStatus]:
        now = time.monotonic()
        with self._lock:
            return [
                NodeMonitorStatus(
                    rank=rank,
                    hostname=host_identity(host),
                    observed_at=sample.observed_at
                    if (sample := self._fresh_sample(rank, now))
                    else None,
                )
                for rank, host in enumerate(self.hosts)
            ]
