#!/usr/bin/env python3
"""Closed-loop replay of recorded OpenAI Responses requests, streamed, at scale.

Simulates a fleet of coding agents (e.g. 10k Codex sessions) hammering one
`/v1/responses` URL.  `--workers` processes each run one event loop with
`--concurrency` agents; every agent sends a recorded request with
`stream: true`, reads the SSE stream to its end, and immediately sends the
next one.  Total load = workers × concurrency in-flight streams.

    uv run python tests/load/responses_blast.py \\
        --url https://inference-api.alcf.anl.gov/resource_server/<cluster>/<framework>/v1/responses \\
        --requests ./sampled-requests/ --workers 16 --concurrency 625 \\
        --ramp 60 --duration 600

Recorded requests (`--requests`, repeatable) are files or directories of:
  - `*.json`: one request body (or `{"body": {...}}`), or
  - `*.jsonl`: one request body (or `{"body": {...}}`) per line.
Bodies are serialized once at start-up; the hot path only sends bytes.

A stream counts as OK when it ends with a `response.completed` event; a
`response.failed` / `response.incomplete` / `error` event, a non-200 status, a
transport error, or a stream that closes without a terminal event is an error
(tallied by cause).  Requests still in flight when the run ends are cancelled
and not counted.

Live progress prints every `--report-interval` seconds; at the end a summary is
printed and `summary.json` (+ per-request `records-*.jsonl` unless
`--no-records`) is written under `--out`.

Standalone: needs only Python >= 3.11 and aiohttp (uvloop is used if
installed), so it can be copied to any client host.  For 10k+ connections
raise the fd limit (`ulimit -n 1048576`) and widen the ephemeral port range
(Linux: `sysctl net.ipv4.ip_local_port_range="1024 65535"`); one source IP can
open at most ~64k connections to one destination ip:port.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import multiprocessing as mp
import os
import queue
import random
import re
import resource
import shlex
import signal
import ssl
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Any

import aiohttp

# --- SSE scanning ------------------------------------------------------------
# Matched on raw bytes, never JSON-parsed per event.  Text inside a delta is a
# JSON string, so its quotes are escaped and cannot fake these patterns.
_DELTA = re.compile(rb'"type":\s*"response\.[a-z_.]*delta"')
_TERMINAL = re.compile(
    rb'"type":\s*"(response\.completed|response\.failed|response\.incomplete|error)"'
)
_USAGE = re.compile(rb'"(input_tokens|output_tokens|cached_tokens)":\s*(\d+)')
_MESSAGE = re.compile(rb'"(?:message|reason|code)":\s*"((?:[^"\\]|\\.){0,200})"')
_REASON = re.compile(rb'"incomplete_details":\s*\{\s*"reason":\s*"([^"]*)"')
_CARRY = 128  # bytes kept across chunks so a pattern split by a boundary is seen
_TAIL_MAX = 1 << 20  # cap on bytes kept after the terminal event (for usage)

NONCE_MARK = "\u0000NONCE\u0000"
SESSION_HEADER = "X-ALCF-Session-ID"  # gateway sticky-session key


# --- Request corpus ----------------------------------------------------------


def _iter_bodies(path: Path) -> list[dict[str, Any]]:
    files = (
        sorted(p for p in path.rglob("*") if p.is_file()) if path.is_dir() else [path]
    )
    bodies: list[dict[str, Any]] = []
    for f in files:
        if f.suffix == ".jsonl":
            objs = [
                json.loads(line) for line in f.read_text().splitlines() if line.strip()
            ]
        elif f.suffix == ".json":
            objs = [json.loads(f.read_text())]
        else:
            continue
        for obj in objs:
            body = obj.get("body", obj) if isinstance(obj, dict) else None
            if not isinstance(body, dict) or "input" not in body:
                sys.exit(
                    f"{f}: not a Responses request body (no 'input'): {str(obj)[:200]}"
                )
            bodies.append(body)
    return bodies


def load_corpus(args: argparse.Namespace) -> list[tuple[bytes, bytes]]:
    """Each request as (prefix, suffix) bytes; the body is prefix + nonce + suffix.

    With --prefix-nonce off the suffix is empty and no nonce is inserted.
    """
    extra = json.loads(args.extra_body)
    corpus: list[tuple[bytes, bytes]] = []
    for spec in args.requests:
        for body in _iter_bodies(Path(spec)):
            body = {**body, **extra, "stream": True}
            if args.model:
                body["model"] = args.model
            if args.max_output_tokens is not None:
                body["max_output_tokens"] = args.max_output_tokens
            if args.prefix_nonce != "off":
                body["instructions"] = NONCE_MARK + (body.get("instructions") or "")
            raw = json.dumps(body, separators=(",", ":"), ensure_ascii=False)
            if args.prefix_nonce != "off":
                mark = json.dumps(NONCE_MARK)[1:-1]  # as it appears escaped
                pre, post = raw.split(mark, 1)
                corpus.append((pre.encode(), post.encode()))
            else:
                corpus.append((raw.encode(), b""))
    if not corpus:
        sys.exit("No requests found in --requests.")
    return corpus


# --- Worker process ----------------------------------------------------------


class Stats:
    """Per-interval counters, shipped to the parent and reset."""

    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.started = 0
        self.ok = 0
        self.length_capped = 0
        self.errors: Counter[str] = Counter()
        self.ttft: list[float] = []
        self.e2e: list[float] = []
        self.max_gap: list[float] = []
        self.input_tokens = 0
        self.output_tokens = 0
        self.cached_tokens = 0
        self.bytes_in = 0

    def snapshot(self, worker: int, inflight: int) -> dict[str, Any]:
        return {
            "worker": worker,
            "inflight": inflight,
            "started": self.started,
            "ok": self.ok,
            "length_capped": self.length_capped,
            "errors": dict(self.errors),
            "ttft": self.ttft,
            "e2e": self.e2e,
            "max_gap": self.max_gap,
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "cached_tokens": self.cached_tokens,
            "bytes_in": self.bytes_in,
        }


async def _one_request(
    session: aiohttp.ClientSession,
    url: str,
    body: bytes,
    headers: dict[str, str] | None,
    idx: int,
    agent_id: int,
    stats: Stats,
) -> dict[str, Any]:
    rec: dict[str, Any] = {"req": idx, "agent": agent_id, "t": time.time()}
    t0 = time.perf_counter()
    ttft = None
    max_gap = 0.0
    nbytes = 0
    terminal: bytes | None = None
    # The terminal event carries usage / error details *before* its "type"
    # field, so keep the current, unfinished SSE event (from the last blank
    # line on) and take the whole event once its type shows up.
    pending = b""
    tail = b""  # the terminal event and anything after it
    carry = b""
    try:
        async with session.post(url, data=body, headers=headers) as resp:
            rec["status"] = resp.status
            rec["hdr_ms"] = (time.perf_counter() - t0) * 1e3
            if st := resp.headers.get("server-timing"):
                rec["server_timing"] = st
            if resp.status != 200:
                text = (await resp.content.read(2048)).decode(errors="replace")
                rec["error"] = f"http_{resp.status}"
                rec["detail"] = text[:500]
                return rec
            last = time.perf_counter()
            async for chunk in resp.content.iter_any():
                now = time.perf_counter()
                nbytes += len(chunk)
                if terminal is not None:
                    if len(tail) < _TAIL_MAX:
                        tail += chunk
                    continue
                if ttft is None:
                    if _DELTA.search(carry + chunk):
                        ttft = now - t0
                    carry = (carry + chunk)[-_CARRY:]
                else:
                    max_gap = max(max_gap, now - last)
                last = now
                pending += chunk
                if m := _TERMINAL.search(pending):
                    terminal = m.group(1)
                    start = _event_start(pending, m.start())
                    tail = pending[start:]
                    continue
                # Drop finished events ("\n\n" or "\r\n\r\n" ends one).
                cut = _event_start(pending, len(pending))
                if cut:
                    pending = pending[cut:]
    except asyncio.CancelledError:
        raise
    except asyncio.TimeoutError:
        rec["error"] = "timeout"
    except aiohttp.ClientError as exc:
        rec["error"] = type(exc).__name__
        rec["detail"] = str(exc)[:300]
    except OSError as exc:
        rec["error"] = type(exc).__name__
        rec["detail"] = str(exc)[:300]
    e2e = time.perf_counter() - t0
    rec["e2e_ms"] = e2e * 1e3
    rec["bytes"] = nbytes
    stats.bytes_in += nbytes
    if ttft is not None:
        rec["ttft_ms"] = ttft * 1e3
        rec["max_gap_ms"] = max_gap * 1e3
    if "error" in rec:
        return rec
    if terminal is None:
        rec["error"] = "stream_truncated" if nbytes else "empty_stream"
        return rec
    usage = {k.decode(): int(v) for k, v in _USAGE.findall(tail)}
    rec.update(usage)
    if terminal == b"response.incomplete":
        m = _REASON.search(tail)
        reason = m.group(1).decode() if m else "unknown"
        rec["incomplete"] = reason
        if reason != "max_output_tokens":  # hitting the length cap is a success
            rec["error"] = f"incomplete:{reason}"
    elif terminal != b"response.completed":
        rec["error"] = terminal.decode()
        if m := _MESSAGE.search(tail):
            rec["detail"] = m.group(1).decode(errors="replace")
    return rec


def _event_start(buf: bytes, end: int) -> int:
    """Index where the SSE event containing buf[end - 1] begins."""
    cut = max(buf.rfind(b"\n\n", 0, end), buf.rfind(b"\n\r\n", 0, end))
    return 0 if cut < 0 else buf.index(b"\n", cut + 1) + 1


def _record(stats: Stats, rec: dict[str, Any]) -> None:
    if err := rec.get("error"):
        stats.errors[err] += 1
        return
    stats.ok += 1
    stats.length_capped += "incomplete" in rec
    stats.e2e.append(rec["e2e_ms"])
    if "ttft_ms" in rec:
        stats.ttft.append(rec["ttft_ms"])
        stats.max_gap.append(rec["max_gap_ms"])
    stats.input_tokens += rec.get("input_tokens", 0)
    stats.output_tokens += rec.get("output_tokens", 0)
    stats.cached_tokens += rec.get("cached_tokens", 0)


async def _agent(
    agent_id: int,
    session: aiohttp.ClientSession,
    cfg: dict[str, Any],
    corpus: list[tuple[bytes, bytes]],
    stats: Stats,
    inflight: list[int],
    records: Any,
    stop_at: float,
) -> None:
    rng = random.Random(cfg["seed"] * 1_000_003 + agent_id)
    # The agent's identity: a fixed nonce at the start of `instructions` and a
    # matching session ID, so it hits the same prefix cache (and, with sticky
    # sessions enabled on the model, the same backend) for its whole life.
    identity = f"agent-{agent_id:05d}-{rng.getrandbits(48):012x}"
    agent_nonce = f"[{identity}] ".encode()
    headers = {SESSION_HEADER: identity} if cfg["session_id"] else None
    await asyncio.sleep(cfg["ramp"] * rng.random())
    seq = rng.randrange(len(corpus))
    while time.time() < stop_at:
        idx = rng.randrange(len(corpus)) if cfg["random"] else seq % len(corpus)
        seq += 1
        pre, post = corpus[idx]
        if not post:
            body = pre
        elif cfg["prefix_nonce"] == "agent":
            body = pre + agent_nonce + post
        else:
            body = pre + f"[{rng.getrandbits(64):016x}] ".encode() + post
        stats.started += 1
        inflight[0] += 1
        try:
            rec = await _one_request(
                session, cfg["url"], body, headers, idx, agent_id, stats
            )
        finally:
            inflight[0] -= 1
        _record(stats, rec)
        if records is not None:
            records.write(json.dumps(rec) + "\n")
        if "error" in rec and cfg["error_backoff"]:
            await asyncio.sleep(cfg["error_backoff"] * (0.5 + rng.random()))
        elif cfg["think"]:
            await asyncio.sleep(cfg["think"])


async def _worker_main(
    worker: int,
    cfg: dict[str, Any],
    corpus: list[tuple[bytes, bytes]],
    out_q: Any,
    stop_evt: Any,
) -> None:
    if cfg["insecure"]:
        ssl_ctx: ssl.SSLContext | bool = False
    else:
        ssl_ctx = ssl.create_default_context(cafile=cfg["ca"])
    connector = aiohttp.TCPConnector(
        limit=0,
        limit_per_host=0,
        ttl_dns_cache=300,
        ssl=ssl_ctx,
        force_close=cfg["no_keepalive"],
        enable_cleanup_closed=True,
    )
    headers = {
        "Content-Type": "application/json",
        "Accept": "text/event-stream",
        **cfg["headers"],
    }
    if cfg["token"]:
        headers["Authorization"] = f"Bearer {cfg['token']}"
    timeout = aiohttp.ClientTimeout(
        total=None, sock_connect=cfg["connect_timeout"], sock_read=cfg["read_timeout"]
    )
    stats = Stats()
    inflight = [0]
    records = (
        open(Path(cfg["out"]) / f"records-{worker:03d}.jsonl", "w", buffering=1 << 20)
        if cfg["records"]
        else None
    )
    stop_at = cfg["start_at"] + cfg["duration"] if cfg["duration"] else float("inf")
    # Workers are spawned together but start agents at a shared wall-clock time.
    await asyncio.sleep(max(0.0, cfg["start_at"] - time.time()))
    async with aiohttp.ClientSession(
        connector=connector,
        headers=headers,
        timeout=timeout,
        read_bufsize=1 << 18,
        auto_decompress=True,
    ) as session:
        base = worker * cfg["concurrency"]
        tasks = [
            asyncio.create_task(
                _agent(
                    base + i, session, cfg, corpus, stats, inflight, records, stop_at
                )
            )
            for i in range(cfg["concurrency"])
        ]
        try:
            next_report = time.monotonic() + cfg["report_interval"]
            while time.time() < stop_at and not stop_evt.is_set():
                if all(t.done() for t in tasks):
                    break
                await asyncio.sleep(min(0.25, max(0.0, next_report - time.monotonic())))
                if time.monotonic() >= next_report:
                    out_q.put(stats.snapshot(worker, inflight[0]))
                    stats.reset()
                    next_report += cfg["report_interval"]
        finally:
            for t in tasks:
                t.cancel()
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for r in results:
                if isinstance(r, BaseException) and not isinstance(
                    r, asyncio.CancelledError
                ):
                    stats.errors[f"agent_crash:{type(r).__name__}"] += 1
            out_q.put(stats.snapshot(worker, 0))
            out_q.put({"worker": worker, "done": True})
            if records is not None:
                records.close()


def worker_entry(
    worker: int,
    cfg: dict[str, Any],
    corpus: list[tuple[bytes, bytes]],
    out_q: Any,
    stop_evt: Any,
) -> None:
    signal.signal(signal.SIGINT, signal.SIG_IGN)  # the parent coordinates shutdown
    _raise_nofile()
    try:
        import uvloop  # type: ignore[import-not-found,unused-ignore]

        runner = uvloop.run
    except ImportError:
        runner = asyncio.run
    runner(_worker_main(worker, cfg, corpus, out_q, stop_evt))


def _raise_nofile() -> int:
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    target = hard if hard != resource.RLIM_INFINITY else 1 << 20
    for want in (target, 1 << 20, 1 << 16, 10240):
        if want <= soft:
            break
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (want, hard))
            return want
        except (ValueError, OSError):
            continue
    return soft


# --- Parent: aggregation and reporting ----------------------------------------


def _pct(values: list[float], q: float) -> float:
    if not values:
        return float("nan")
    s = sorted(values)
    return s[min(len(s) - 1, int(q * len(s)))]


def _fmt_ms(values: list[float]) -> str:
    if not values:
        return "-"
    return "/".join(f"{_pct(values, q) / 1e3:.1f}" for q in (0.5, 0.9, 0.99)) + "s"


class Totals:
    def __init__(self) -> None:
        self.started = 0
        self.ok = 0
        self.length_capped = 0
        self.errors: Counter[str] = Counter()
        self.ttft: list[float] = []
        self.e2e: list[float] = []
        self.max_gap: list[float] = []
        self.input_tokens = 0
        self.output_tokens = 0
        self.cached_tokens = 0
        self.bytes_in = 0

    def add(self, s: dict[str, Any]) -> None:
        self.started += s["started"]
        self.ok += s["ok"]
        self.length_capped += s["length_capped"]
        self.errors.update(s["errors"])
        self.ttft += s["ttft"]
        self.e2e += s["e2e"]
        self.max_gap += s["max_gap"]
        self.input_tokens += s["input_tokens"]
        self.output_tokens += s["output_tokens"]
        self.cached_tokens += s["cached_tokens"]
        self.bytes_in += s["bytes_in"]


def _get_token(args: argparse.Namespace) -> str | None:
    if args.no_auth:
        return None
    if token := os.environ.get("FIRST_TOKEN"):
        return token
    try:
        out = subprocess.run(
            shlex.split(args.token_cmd), capture_output=True, text=True, check=True
        )
    except (OSError, subprocess.CalledProcessError) as exc:
        sys.exit(
            f"Could not get a token with {args.token_cmd!r} ({exc}). "
            "Refresh your login, set FIRST_TOKEN, or pass --no-auth."
        )
    return out.stdout.strip()


def main() -> None:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    p.add_argument("--url", required=True, help="full .../v1/responses URL")
    p.add_argument(
        "--requests",
        action="append",
        required=True,
        help="recorded request file or directory (repeatable)",
    )
    p.add_argument(
        "-w",
        "--workers",
        type=int,
        default=os.cpu_count() or 1,
        help="worker processes (default: all cores)",
    )
    p.add_argument(
        "-c",
        "--concurrency",
        type=int,
        default=64,
        help="concurrent streams per worker",
    )
    p.add_argument(
        "--duration", type=float, default=0, help="seconds to run (0: until Ctrl-C)"
    )
    p.add_argument(
        "--ramp",
        type=float,
        default=30.0,
        help="spread agent start times over this many seconds",
    )
    p.add_argument("--think-ms", type=float, default=0.0, help="pause between requests")
    p.add_argument(
        "--error-backoff-ms",
        type=float,
        default=0.0,
        help="pause after a failed request (avoids a hot error spin)",
    )
    p.add_argument(
        "--sequential",
        action="store_true",
        help="cycle through the corpus instead of random picks",
    )
    p.add_argument("--model", help="override the recorded 'model'")
    p.add_argument("--max-output-tokens", type=int, help="override max_output_tokens")
    p.add_argument("--extra-body", default="{}", help="JSON merged into every body")
    p.add_argument(
        "--prefix-nonce",
        choices=["agent", "request", "off"],
        default="agent",
        help="random string put at the start of 'instructions': 'agent' (default) "
        "keeps one per agent for its whole life, so each agent has its own warm "
        "prefix; 'request' makes every request a cold prefix; 'off' replays "
        "bodies verbatim (everything shares one cached prefix)",
    )
    p.add_argument(
        "--no-session-id",
        action="store_true",
        help=f"don't send each agent's identity as {SESSION_HEADER} "
        "(the gateway's sticky-session key)",
    )
    p.add_argument(
        "-H",
        "--header",
        action="append",
        default=[],
        help="extra header 'Name: value' (repeatable)",
    )
    p.add_argument("--token-cmd", default="alcf-tokens get-token inference")
    p.add_argument("--no-auth", action="store_true")
    p.add_argument("--insecure", action="store_true", help="skip TLS verification")
    p.add_argument("--ca", help="CA bundle")
    p.add_argument(
        "--no-keepalive", action="store_true", help="new connection per request"
    )
    p.add_argument("--connect-timeout", type=float, default=30.0)
    p.add_argument(
        "--read-timeout",
        type=float,
        default=600.0,
        help="max seconds between bytes of one response",
    )
    p.add_argument("--report-interval", type=float, default=5.0)
    p.add_argument("--seed", type=int, default=0)
    p.add_argument(
        "--no-records",
        action="store_true",
        help="skip the per-request records-*.jsonl files",
    )
    p.add_argument("--out", default="loadtest-runs", help="parent output directory")
    p.add_argument("--name", default="responses-blast")
    args = p.parse_args()

    corpus = load_corpus(args)
    sizes = sorted(len(a) + len(b) for a, b in corpus)
    total = args.workers * args.concurrency
    run_dir = Path(args.out) / f"{args.name}-{datetime.now():%Y%m%d-%H%M%S}"
    run_dir.mkdir(parents=True, exist_ok=True)
    nofile = _raise_nofile()
    print(
        f"{len(corpus)} recorded requests, {sizes[0] / 1e3:.1f}-{sizes[-1] / 1e3:.1f} kB\n"
        f"{args.workers} workers × {args.concurrency} = {total} concurrent streams "
        f"→ {args.url}\nresults in {run_dir}/",
        flush=True,
    )
    if args.concurrency + 64 > nofile:
        print(f"⚠ fd limit {nofile} < per-worker concurrency; raise `ulimit -n`.")

    headers = {}
    for h in args.header:
        name, _, value = h.partition(":")
        headers[name.strip()] = value.strip()
    cfg = {
        "url": args.url,
        "token": _get_token(args),
        "headers": headers,
        "concurrency": args.concurrency,
        "duration": args.duration,
        "ramp": args.ramp,
        "think": args.think_ms / 1e3,
        "error_backoff": args.error_backoff_ms / 1e3,
        "random": not args.sequential,
        "prefix_nonce": args.prefix_nonce,
        "session_id": not args.no_session_id,
        "insecure": args.insecure,
        "ca": args.ca,
        "no_keepalive": args.no_keepalive,
        "connect_timeout": args.connect_timeout,
        "read_timeout": args.read_timeout,
        "report_interval": args.report_interval,
        "records": not args.no_records,
        "out": str(run_dir),
        "seed": args.seed,
        "start_at": time.time() + 2.0 + 0.05 * args.workers,  # time for spawn
    }
    meta = {k: v for k, v in vars(args).items()}
    meta.update(
        corpus_size=len(corpus),
        total_concurrency=total,
        started_at=datetime.now().isoformat(timespec="seconds"),
    )
    (run_dir / "meta.json").write_text(json.dumps(meta, indent=2) + "\n")

    ctx = mp.get_context("spawn")
    out_q = ctx.Queue()
    stop_evt = ctx.Event()
    procs = [
        ctx.Process(
            target=worker_entry, args=(i, cfg, corpus, out_q, stop_evt), daemon=True
        )
        for i in range(args.workers)
    ]
    for proc in procs:
        proc.start()

    def _stop(*_: Any) -> None:
        if stop_evt.is_set():
            print("\nforce quit", flush=True)
            for proc in procs:
                proc.kill()
            os._exit(130)
        print("\nstopping (Ctrl-C again to force) ...", flush=True)
        stop_evt.set()

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    totals = Totals()
    interval = Totals()
    inflight: dict[int, int] = {}
    done: set[int] = set()
    t_start = cfg["start_at"]
    last_print = t_start
    print(
        f"{'elapsed':>7} {'inflight':>8} {'ok/s':>7} {'err/s':>6} {'out tok/s':>10} "
        f"{'MB/s':>6}  ttft p50/90/99     e2e p50/90/99      errors"
    )
    while len(done) < len(procs):
        try:
            msg = out_q.get(timeout=0.5)
        except queue.Empty:
            if not any(proc.is_alive() for proc in procs) and out_q.empty():
                break
            msg = None
        if msg is not None:
            if msg.get("done"):
                done.add(msg["worker"])
            else:
                inflight[msg["worker"]] = msg["inflight"]
                totals.add(msg)
                interval.add(msg)
        now = time.time()
        if now - last_print >= args.report_interval and now > t_start:
            dt = now - last_print
            nerr = sum(interval.errors.values())
            top = ", ".join(f"{k}={v}" for k, v in interval.errors.most_common(3))
            print(
                f"{now - t_start:6.0f}s {sum(inflight.values()):8d} "
                f"{interval.ok / dt:7.1f} {nerr / dt:6.1f} "
                f"{interval.output_tokens / dt:10.0f} {interval.bytes_in / dt / 1e6:6.1f}  "
                f"{_fmt_ms(interval.ttft):<18} {_fmt_ms(interval.e2e):<18} {top}",
                flush=True,
            )
            interval = Totals()
            last_print = now
    for proc in procs:
        proc.join(timeout=10)

    wall = max(1e-9, time.time() - t_start)
    nerr = sum(totals.errors.values())
    finished = totals.ok + nerr
    summary = {
        "url": args.url,
        "total_concurrency": total,
        "wall_s": wall,
        "started": totals.started,
        "ok": totals.ok,
        "ok_length_capped": totals.length_capped,
        "errors": dict(totals.errors.most_common()),
        "error_rate": nerr / finished if finished else 0.0,
        "ok_per_s": totals.ok / wall,
        "input_tokens": totals.input_tokens,
        "cached_tokens": totals.cached_tokens,
        "output_tokens": totals.output_tokens,
        "output_tok_per_s": totals.output_tokens / wall,
        "input_tok_per_s": totals.input_tokens / wall,
        "mb_in_per_s": totals.bytes_in / wall / 1e6,
        **{
            f"{name}_ms": {
                f"p{int(q * 100)}": _pct(vals, q) for q in (0.5, 0.9, 0.95, 0.99)
            }
            for name, vals in (
                ("ttft", totals.ttft),
                ("e2e", totals.e2e),
                ("max_gap", totals.max_gap),
            )
        },
    }
    (run_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(
        f"\n== {wall:.0f}s, {total} concurrent streams ==\n"
        f"ok {totals.ok} ({summary['ok_per_s']:.1f}/s; {totals.length_capped} "
        f"stopped at max_output_tokens), errors {nerr} "
        f"({summary['error_rate']:.1%}), cancelled at end "
        f"{totals.started - finished}\n"
        f"tokens/s: in {summary['input_tok_per_s']:.0f} "
        f"(cached {totals.cached_tokens / wall:.0f}), "
        f"out {summary['output_tok_per_s']:.0f}\n"
        f"ttft p50/90/99 {_fmt_ms(totals.ttft)}, e2e {_fmt_ms(totals.e2e)}, "
        f"max gap {_fmt_ms(totals.max_gap)}"
    )
    for err, n in totals.errors.most_common():
        print(f"  {err}: {n}")
    print(f"results in {run_dir}/")


if __name__ == "__main__":
    main()
