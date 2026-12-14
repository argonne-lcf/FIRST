#!/usr/bin/env python3
"""Triage recent gateway errors from the structured JSON logs.

Pulls ``docker compose logs inference-gateway`` for a recent window (default
5 minutes), joins the ``request`` / ``inference`` / ``response`` structured
events by ``request_id``, and rolls failed requests up by

    (time window, user, model, deployment, error code)

It prints a summary table, then for each group: the error reasons, a sample
request id, and the gateway WARNING/ERROR records and tracebacks tied to those
requests, deduplicated and counted.  Tracebacks are condensed to the gateway's
own frames plus the frame that raised; library frames are collapsed.

Requests whose final response succeeded but needed a retry show up as
``<outcome> (recovered)`` rows, since a failing backend often surfaces there
first.  Log records not tied to a failed request are listed at the end.

Replicas are found by the labels Compose puts on every container, and read
with plain ``docker logs``, so this runs from any directory as any user in the
``docker`` group: no Compose project folder or ``.env`` needed.  Each replica's
stdout and stderr are merged in time order.  Stdlib only (Python 3.9+).

    gateway_error_miner.py                       # last 5 minutes
    gateway_error_miner.py --since 1h --bucket 15
    gateway_error_miner.py --project first       # if several stacks share the host
    gateway_error_miner.py --input saved.log     # saved `docker compose logs` (- = stdin)

Run it from a laptop without installing it on the host (the script is read
from stdin, so the copy in your checkout is always the one that runs):

    gwerr() {
        ssh gateway-vm python3 - "$(printf '%q ' "$@")" \
            < ~/code/inference-gateway/scripts/gateway_error_miner.py
    }
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Iterable, Iterator

# Packages whose frames are always worth showing in a traceback.
OWN_PACKAGES = ("first_gateway", "first_common", "first_pilot", "alcf_ai")
STRUCTURED_STREAMS = {"request", "response", "inference"}
WARN_LEVELS = {"WARNING", "ERROR", "CRITICAL"}

# `docker compose logs` prefixes each line with "<container>  | ".
_PREFIX_RE = re.compile(r"^(?P<container>[\w.-]+)\s+\|\s?(?P<rest>.*)$")
# `--timestamps` adds an RFC 3339 time (nanoseconds) before the line.
_DOCKER_TS_RE = re.compile(
    r"^(?P<ts>\d{4}-\d{2}-\d{2}T[\d:.]+(?:Z|[+-]\d{2}:\d{2}))\s(?P<rest>.*)$"
)
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")

_UUID_RE = re.compile(
    r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I
)
_HEX_RE = re.compile(r"\b(?:0x)?[0-9a-f]{12,}\b", re.I)
_IP_RE = re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}(?::\d+)?\b")
_NUM_RE = re.compile(r"(?<![\w.-])\d+(?:\.\d+)?(?:ms|s|m|h|x)?(?![\w.])")

_FRAME_RE = re.compile(
    r'^\s*File "(?P<file>[^"]+)", line (?P<line>\d+), in (?P<func>.+)$'
)
_CARET_RE = re.compile(r"^\s*[\^~\s]+$")
# Pydantic puts the failing fields on the lines after the exception line.
_VALIDATION_RE = re.compile(r"\b\d+ validation errors? for ")
_VALIDATION_MSG_RE = re.compile(r"^  \S.*\[type=\w+")
_INPUT_VALUE_RE = re.compile(r"input_value=.*, input_type=")
_MAX_VALIDATION_DETAILS = 5
_GROUP_SEP_RE = re.compile(r"^\s*\+[-+ \d.]*(?:more exceptions)?[-+ ]*$")
_GROUP_PIPE_RE = re.compile(r"^\s*\|\s?")
# Problem lines in non-JSON output (Python warnings, crashes, worker exits).
_PLAIN_PROBLEM_RE = re.compile(
    r"(Warning|Error|Exception)\b|\b(ERROR|CRITICAL|Killed|exited|Aborted)\b"
)
_CHAIN_MARKERS = (
    "The above exception was the direct cause",
    "During handling of the above exception",
)


def normalize(text: str, limit: int = 240) -> str:
    """Strip request-specific values so near-identical messages dedup together."""
    text = _UUID_RE.sub("<uuid>", text)
    text = _HEX_RE.sub("<hex>", text)
    text = _IP_RE.sub("<ip>", text)
    text = _NUM_RE.sub("<n>", text)
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 1] + "…"


def short(text: str | None, width: int) -> str:
    text = text or "-"
    return text if len(text) <= width else text[: width - 1] + "…"


def parse_time(value: str | None) -> datetime | None:
    if not value:
        return None
    value = value.replace("Z", "+00:00")
    # Docker emits nanoseconds; fromisoformat accepts at most microseconds.
    value = re.sub(r"(\.\d{6})\d+", r"\1", value)
    try:
        dt = datetime.fromisoformat(value)
    except ValueError:
        return None
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# Input
# ---------------------------------------------------------------------------


@dataclass
class Line:
    container: str
    time: datetime | None
    text: str
    record: dict[str, Any] | None  # parsed JSON object, if the line was one


PROJECT_LABEL = "com.docker.compose.project"
SERVICE_LABEL = "com.docker.compose.service"


def find_containers(service: str, project: str | None) -> list[str]:
    """Names of the service's containers (stopped ones too: a crashed replica's
    last words matter), via the labels Compose sets on each container."""
    cmd = ["docker", "ps", "-a", "--filter", f"label={SERVICE_LABEL}={service}"]
    if project:
        cmd += ["--filter", f"label={PROJECT_LABEL}={project}"]
    cmd += ["--format", f'{{{{.Names}}}}\t{{{{.Label "{PROJECT_LABEL}"}}}}']
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, check=True).stdout
    except (OSError, subprocess.CalledProcessError) as exc:
        detail = getattr(exc, "stderr", "") or exc
        sys.exit(f"docker ps failed: {detail}")
    rows = [line.split("\t", 1) for line in out.splitlines() if line.strip()]
    projects = sorted({proj for _, proj in rows})
    if not rows:
        where = f" in project {project!r}" if project else ""
        sys.exit(f"no containers for service {service!r}{where}")
    if len(projects) > 1:
        sys.exit(
            f"service {service!r} runs in several Compose projects "
            f"({', '.join(projects)}); pick one with --project"
        )
    return sorted(name for name, _ in rows)


def _container_logs(name: str, since: str) -> list[tuple[datetime, int, str]]:
    # stderr folded into stdout: crash tracebacks and Python warnings land there.
    proc = subprocess.run(
        ["docker", "logs", "--since", since, "--timestamps", name],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        errors="replace",
    )
    if proc.returncode != 0:
        print(
            f"warning: docker logs {name} failed: {proc.stdout[-300:]}", file=sys.stderr
        )
        return []
    lines = []
    when = datetime.min.replace(tzinfo=timezone.utc)
    for n, line in enumerate(proc.stdout.splitlines()):
        if m := _DOCKER_TS_RE.match(line):
            when = parse_time(m["ts"]) or when
        # (time, position) keeps a replica's own order among equal timestamps.
        lines.append((when, n, f"{name}  | {line}"))
    return lines


def read_docker_logs(service: str, project: str | None, since: str) -> list[str]:
    """Every replica's recent log lines, merged in time order, in the
    ``<container>  | <timestamp> <line>`` shape of ``docker compose logs``."""
    names = find_containers(service, project)
    print(f"reading {since} of logs from {', '.join(names)}", file=sys.stderr)
    with ThreadPoolExecutor(max_workers=min(8, len(names))) as pool:
        per_container = list(pool.map(lambda n: _container_logs(n, since), names))
    merged = sorted(line for lines in per_container for line in lines)
    return [text for _, _, text in merged]


def parse_lines(raw: Iterable[str], default_container: str) -> Iterator[Line]:
    for raw_line in raw:
        text = _ANSI_RE.sub("", raw_line.rstrip("\n"))
        container = default_container
        if m := _PREFIX_RE.match(text):
            container, text = m["container"], m["rest"]
        ts = None
        if m := _DOCKER_TS_RE.match(text):
            ts, text = parse_time(m["ts"]), m["rest"]
        record = None
        if text.startswith("{"):
            try:
                obj = json.loads(text)
            except json.JSONDecodeError:
                obj = None
            if isinstance(obj, dict):
                record = obj
                ts = parse_time(obj.get("timestamp")) or ts
        yield Line(container, ts, text, record)


# ---------------------------------------------------------------------------
# Traceback condensing
# ---------------------------------------------------------------------------


def _lib_name(path: str) -> str:
    m = re.search(r"(?:site|dist)-packages/([^/]+)", path)
    if m:
        return m.group(1).removesuffix(".py")
    m = re.search(r"/python3\.\d+/([^/]+)", path)
    return m.group(1).removesuffix(".py") if m else path.rsplit("/", 1)[-1]


def _is_own(path: str) -> bool:
    return any(f"/{pkg}/" in path for pkg in OWN_PACKAGES) or (
        "site-packages" not in path and "/python3." not in path and "<" not in path
    )


@dataclass
class _Frame:
    file: str
    line: str
    func: str
    source: str = ""


@dataclass
class _Segment:
    frames: list[_Frame] = field(default_factory=list)
    exception: str = ""
    details: list[str] = field(default_factory=list)  # pydantic "field: problem"
    chain: str = ""  # how this exception led to the next one in its chain
    subs: list[list[_Segment]] = field(default_factory=list)  # ExceptionGroup members


def _validation_details(lines: list[str]) -> list[str]:
    """Return "field: problem" for each error following a pydantic exception line.

    Input values are dropped: they can hold user details or prompt text.
    """
    details: list[str] = []
    loc = ""
    for line in lines:
        line = _GROUP_PIPE_RE.sub("", line, count=1)
        if _VALIDATION_MSG_RE.match(line):
            msg = _INPUT_VALUE_RE.sub("input_type=", line.strip())
            details.append(f"{loc}: {msg}" if loc else msg)
            loc = ""
        elif line.startswith("    For further information"):
            continue
        elif line.strip() and not line.startswith(" ") and not loc:
            loc = line.strip()
        else:
            break
    return details


def _parse_traceback(text: str) -> list[_Segment]:
    """Parse traceback text into a chain of segments, oldest exception first.

    Handles ``raise ... from``/implicit chaining and ExceptionGroup members (the
    ``  | `` indented blocks), which become ``subs`` of the group's segment.
    """
    top: list[_Segment] = [_Segment()]
    chain = top  # the chain the current segment belongs to
    group: _Segment | None = None
    lines = text.splitlines()
    i = 0
    while i < len(lines):
        line = lines[i]
        i += 1
        if _GROUP_SEP_RE.match(line):
            continue
        line = _GROUP_PIPE_RE.sub("", line, count=1)
        if not line.strip() or _CARET_RE.match(line):
            continue
        cur = chain[-1]
        if m := _FRAME_RE.match(line):
            frame = _Frame(m["file"], m["line"], m["func"].strip())
            if i < len(lines):
                nxt = _GROUP_PIPE_RE.sub("", lines[i], count=1)
                if (
                    nxt.startswith("    ")
                    and not _FRAME_RE.match(nxt)
                    and not _CARET_RE.match(nxt)
                ):
                    frame.source = nxt.strip()
                    i += 1
            cur.frames.append(frame)
            continue
        stripped = line.strip()
        if any(stripped.startswith(marker) for marker in _CHAIN_MARKERS):
            cur.chain = "caused" if "direct cause" in stripped else "during"
            chain.append(_Segment())
            continue
        if stripped.startswith(("Traceback (most recent", "Exception Group Traceback")):
            if cur.exception and group is not None:
                # The next member of the most recent ExceptionGroup.
                chain = [_Segment()]
                group.subs.append(chain)
            continue
        if not line.startswith(" ") and not cur.exception and cur.frames:
            cur.exception = stripped
            if _VALIDATION_RE.search(stripped):
                cur.details = _validation_details(lines[i:])
            if re.match(r"^[\w.]*ExceptionGroup\b", stripped):
                group = cur
        # Other unindented lines: the log message the plain formatter prints
        # before the traceback, or continuation lines of a multi-line message.
    return [s for s in top if s.frames or s.exception]


def _frame_path(path: str) -> str:
    for pkg in OWN_PACKAGES:
        if f"/{pkg}/" in path:
            return pkg + "/" + path.split(f"/{pkg}/", 1)[1]
    if path.startswith("<") or _is_own(path):
        return path
    return _lib_name(path) + ":" + path.rsplit("/", 1)[-1]


def condense_traceback(text: str) -> tuple[tuple[str, ...], list[str]]:
    """Return (dedup signature, condensed display lines) for a traceback.

    The most recent exception comes first, with the gateway's frames and the
    frame that raised it (library frames collapsed to a count); each earlier
    exception in the chain follows, trimmed to the gateway's frames.
    """
    signature: list[str] = []
    out: list[str] = []

    def show_frames(seg: _Segment, indent: str, raise_site: bool) -> None:
        keep = {k for k, fr in enumerate(seg.frames) if _is_own(fr.file)}
        if raise_site and seg.frames:
            keep.add(len(seg.frames) - 1)
        skipped: list[str] = []

        def flush() -> None:
            if skipped and raise_site:
                libs = ", ".join(dict.fromkeys(skipped))
                out.append(f"{indent}  … {len(skipped)} frame(s) in {libs}")
            skipped.clear()

        for k, fr in enumerate(seg.frames):
            if k not in keep:
                skipped.append(_lib_name(fr.file))
                continue
            flush()
            path = _frame_path(fr.file)
            out.append(f"{indent}  {path}:{fr.line} in {fr.func}")
            if fr.source:
                out.append(f"{indent}      {short(fr.source, 110)}")
            signature.append(f"{path}:{fr.func}")
        flush()

    def show_chain(segments: list[_Segment], indent: str, first_label: str) -> None:
        for n, seg in enumerate(reversed(segments)):
            exc = short(seg.exception or "(exception line missing)", 300)
            signature.append(normalize(exc, 120))
            if n == 0:
                out.append(f"{indent}{first_label}{exc}")
            else:
                label = "caused by" if seg.chain == "caused" else "while handling"
                out.append(f"{indent}↳ {label}: {exc}")
            for detail in seg.details[:_MAX_VALIDATION_DETAILS]:
                signature.append(normalize(detail, 120))
                out.append(f"{indent}    {short(detail, 300)}")
            if (extra := len(seg.details) - _MAX_VALIDATION_DETAILS) > 0:
                out.append(f"{indent}    … {extra} more validation error(s)")
            show_frames(seg, indent, raise_site=(n == 0))
            # Identical group members (a fan-out failing the same way) once, counted.
            members: dict[tuple[str, ...], tuple[int, list[_Segment]]] = {}
            for sub in seg.subs:
                sub = [s for s in sub if s.frames or s.exception]
                key = tuple(normalize(s.exception, 120) for s in sub)
                count, _ = members.get(key, (0, sub))
                members[key] = (count + 1, sub)
            for count, sub in members.values():
                show_chain(sub, indent + "    ", f"⊂ member [{count}×]: ")

    show_chain(_parse_traceback(text), "", "")
    return tuple(signature), [f"  {line}" for line in out]


def split_traceback(rec: dict[str, Any]) -> tuple[str, str | None]:
    """Split a log record into (message, traceback text or None).

    The gateway logs through a QueueHandler, whose ``prepare()`` folds the
    formatted traceback into ``message`` and clears ``exc_info``; records from
    other setups may still carry ``exc_info``/``stack_info`` separately.
    """
    msg = str(rec.get("message", ""))
    for key in ("exc_info", "stack_info"):
        if isinstance(rec.get(key), str) and rec[key].strip():
            return msg, rec[key]
    for marker in (
        "\nTraceback (most recent call last)",
        "\n  + Exception Group Traceback",
    ):
        if marker in msg:
            head, _, tail = msg.partition(marker)
            return head, marker.lstrip("\n") + tail
    return msg, None


# ---------------------------------------------------------------------------
# Aggregation
# ---------------------------------------------------------------------------


@dataclass
class Request:
    request_id: str
    container: str = "?"
    time: datetime | None = None
    request: dict[str, Any] | None = None
    response: dict[str, Any] | None = None
    attempts: list[dict[str, Any]] = field(default_factory=list)
    logs: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class LogNote:
    """A deduplicated WARNING/ERROR message or traceback."""

    level: str
    head: str
    body: list[str] = field(default_factory=list)
    count: int = 0
    first: datetime | None = None
    last: datetime | None = None

    def add(self, when: datetime | None) -> None:
        self.count += 1
        if when:
            self.first = min(self.first or when, when)
            self.last = max(self.last or when, when)


class NoteSet:
    def __init__(self) -> None:
        self.notes: dict[tuple[Any, ...], LogNote] = {}

    def add_record(self, rec: dict[str, Any], when: datetime | None) -> None:
        level = str(rec.get("level", "?"))
        logger = rec.get("logger", "?")
        head, exc = split_traceback(rec)
        msg = normalize(head)
        if exc:
            self.add_traceback(exc, when, level=level, context=f"{logger}: {msg}")
            return
        key = ("msg", level, logger, msg)
        note = self.notes.get(key)
        if note is None:
            note = self.notes[key] = LogNote(level, f"{logger}: {msg}")
        note.add(when)

    def add_traceback(
        self,
        text: str,
        when: datetime | None,
        level: str = "TRACEBACK",
        context: str = "",
    ) -> tuple[str, ...]:
        sig, body = condense_traceback(text)
        key = ("tb", sig)
        note = self.notes.get(key)
        if note is None:
            head = context or (body[-1].strip() if body else "traceback")
            note = self.notes[key] = LogNote(level, head, body)
        note.add(when)
        return sig

    def sorted(self) -> list[LogNote]:
        rank = {"CRITICAL": 0, "ERROR": 1, "TRACEBACK": 1, "WARNING": 2}
        return sorted(
            self.notes.values(), key=lambda n: (rank.get(n.level, 3), -n.count)
        )


@dataclass
class Group:
    window: datetime
    user: str
    model: str
    deployment: str
    code: str
    requests: list[Request] = field(default_factory=list)
    attempts: int = 0
    reasons: Counter[str] = field(default_factory=Counter)
    notes: NoteSet = field(default_factory=NoteSet)


def floor_window(when: datetime | None, minutes: int) -> datetime:
    when = when or datetime.fromtimestamp(0, timezone.utc)
    return when.replace(
        minute=when.minute - when.minute % minutes, second=0, microsecond=0
    )


def error_body(response: dict[str, Any]) -> dict[str, Any]:
    body = response.get("body")
    if not isinstance(body, str):
        return {}
    try:
        parsed = json.loads(body)
    except json.JSONDecodeError:
        return {"message": body}
    if not isinstance(parsed, dict):
        return {}
    err = parsed.get("error", parsed)
    if isinstance(err, str):
        return {"message": err}
    return err if isinstance(err, dict) else {}


def classify(
    req: Request, min_status: int, ignore: set[int]
) -> tuple[str, list[str]] | None:
    """Return (error code, reasons) for a request worth reporting, else None."""
    resp, attempts = req.response, req.attempts
    failed_attempts = [a for a in attempts if a.get("outcome") not in (None, "success")]
    reasons = [
        normalize(f"{a.get('outcome')}: {a.get('error') or '-'}")
        for a in failed_attempts
    ]
    status = resp.get("status_code") if resp else None

    if isinstance(status, int) and status >= min_status and status not in ignore:
        err = error_body(resp)  # type: ignore[arg-type]
        code = err.get("code") or err.get("type") or (resp or {}).get("outcome")
        if not code and failed_attempts:
            code = failed_attempts[-1].get("outcome")
        if err.get("message"):
            reasons.append(normalize(f"response: {err['message']}"))
        if not reasons:
            reasons.append("(no error body; uncaught exception or broken stream)")
        return f"{status} {code or 'unknown'}", reasons
    if status is None and failed_attempts:
        # Response not in the window (yet): judge by the last attempt.
        last = failed_attempts[-1]
        if attempts[-1] is last:
            return f"??? {last.get('outcome')}", reasons
    if isinstance(status, int) and status < 400 and failed_attempts:
        outcome = failed_attempts[-1].get("outcome")
        return f"{status} {outcome} (recovered)", reasons
    return None


def user_label(req: Request) -> str:
    for src in (req.request, req.response, *req.attempts):
        if not src:
            continue
        for key in ("username", "user_name"):
            if src.get(key):
                return str(src[key])
    for src in (req.response, *req.attempts, req.request):
        if src and src.get("user_id"):
            return str(src["user_id"])[:8]
    if req.response and req.response.get("auth_attempted"):
        return "(auth failed)"
    return "(anonymous)"


def first_of(req: Request, key: str) -> str | None:
    for src in (req.response, *reversed(req.attempts)):
        if src and src.get(key):
            return str(src[key])
    return None


@dataclass
class Report:
    groups: list[Group]
    other: NoteSet
    totals: Counter[str]
    span: tuple[datetime | None, datetime | None]


def analyze(
    lines: Iterable[Line], bucket: int, min_status: int, ignore: set[int]
) -> Report:
    requests: dict[str, Request] = {}
    loose: list[tuple[Line, dict[str, Any]]] = []  # WARN+ records without a request
    plain_blocks: list[tuple[Line, list[str]]] = []  # non-JSON multi-line output
    open_block: dict[str, tuple[Line, list[str]]] = {}
    # Last bodyless 500 per container, to attribute "Uncaught Exception" logs,
    # which Starlette emits after the request contextvar is reset.
    recent_500: dict[str, Request] = {}
    totals: Counter[str] = Counter()
    first: datetime | None = None
    last: datetime | None = None

    def close_block(container: str) -> None:
        if container in open_block:
            plain_blocks.append(open_block.pop(container))

    for line in lines:
        if line.time:
            first = min(first or line.time, line.time)
            last = max(last or line.time, line.time)
        rec = line.record
        if rec is None:
            if not line.text.strip():
                continue
            # Plain text: the stderr copy of a traceback, a crash, or startup chatter.
            if line.container in open_block:
                open_block[line.container][1].append(line.text)
            else:
                open_block[line.container] = (line, [line.text])
            continue
        close_block(line.container)
        totals["json lines"] += 1

        rid = rec.get("request_id")
        stream = rec.get("stream") if rec.get("message") == rec.get("stream") else None
        if stream in STRUCTURED_STREAMS and rid:
            req = requests.setdefault(rid, Request(rid))
            req.container = line.container
            req.time = req.time or line.time
            if stream == "request":
                req.request = rec
            elif stream == "inference":
                req.attempts.append(rec)
            else:
                req.response = rec
                totals["responses"] += 1
                if rec.get("status_code") == 500 and not rec.get("body"):
                    recent_500[line.container] = req
            continue

        if rec.get("level") not in WARN_LEVELS:
            continue
        if not rid and "Uncaught Exception" in str(rec.get("message", "")):
            cand = recent_500.get(line.container)
            if (
                cand
                and cand.time
                and line.time
                and abs((line.time - cand.time).total_seconds()) < 5
                and (cand.response or {}).get("path", "\0") in str(rec.get("message"))
            ):
                rid = cand.request_id
                del recent_500[line.container]
        if rid:
            requests.setdefault(
                rid, Request(rid, line.container, line.time)
            ).logs.append(rec)
        else:
            loose.append((line, rec))
    for container in list(open_block):
        close_block(container)

    groups: dict[tuple[Any, ...], Group] = {}
    other = NoteSet()
    for req in requests.values():
        verdict = classify(req, min_status, ignore)
        if verdict is None:
            for rec in req.logs:
                other.add_record(rec, parse_time(rec.get("timestamp")))
            continue
        code, reasons = verdict
        totals[
            "failed requests" if "(recovered)" not in code else "recovered requests"
        ] += 1
        model = first_of(req, "model") or (
            normalize(
                f"{(req.response or {}).get('method', '')} {(req.response or {}).get('path', '')}".strip(),
                60,
            )
            or "-"
        )
        key = (
            floor_window(req.time, bucket),
            user_label(req),
            model,
            first_of(req, "deployment") or "-",
            code,
        )
        group = groups.setdefault(key, Group(*key))
        group.requests.append(req)
        group.attempts += len(req.attempts)
        group.reasons.update(reasons)
        for rec in req.logs:
            group.notes.add_record(rec, parse_time(rec.get("timestamp")))

    # Tracebacks seen in JSON exc_info already; skip their plain stderr copies.
    known_sigs = {
        key[1]
        for ns in [other, *(g.notes for g in groups.values())]
        for key in ns.notes
        if key[0] == "tb"
    }
    for line, rec in loose:
        other.add_record(rec, line.time)
        if exc := split_traceback(rec)[1]:
            known_sigs.add(condense_traceback(exc)[0])
    for line, block in plain_blocks:
        text = "\n".join(block)
        if (
            "Traceback (most recent call last)" in text
            or "Exception Group Traceback" in text
        ):
            sig, _ = condense_traceback(text)
            if sig in known_sigs:
                continue
            lead = block[0].strip()
            if lead.startswith(("Traceback", "+ Exception Group")):
                lead = ""
            other.add_traceback(
                text,
                line.time,
                context=f"[{line.container} stderr] {normalize(lead)}".rstrip(),
            )
        elif _PLAIN_PROBLEM_RE.search(text):
            for ln in block:
                if _PLAIN_PROBLEM_RE.search(ln):
                    plain_key = ("plain", normalize(ln))
                    note = other.notes.get(plain_key)
                    if note is None:
                        note = other.notes[plain_key] = LogNote("STDERR", normalize(ln))
                    note.add(line.time)

    ordered = sorted(groups.values(), key=lambda g: (g.window, -len(g.requests)))
    return Report(ordered, other, totals, (first, last))


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------


def fmt_time(when: datetime | None, local: bool) -> str:
    if when is None:
        return "?"
    return (when.astimezone() if local else when).strftime("%H:%M:%S")


def print_table(rows: list[list[str]], headers: list[str]) -> None:
    widths = [max(len(h), *(len(r[i]) for r in rows)) for i, h in enumerate(headers)]
    print("  ".join(h.ljust(w) for h, w in zip(headers, widths)).rstrip())
    print("  ".join("-" * w for w in widths))
    for row in rows:
        print("  ".join(c.ljust(w) for c, w in zip(row, widths)).rstrip())


def print_notes(
    notes: list[LogNote], limit: int, local: bool, indent: str = "    "
) -> None:
    for note in notes[:limit]:
        span = fmt_time(note.first, local)
        if note.last and note.first and note.last != note.first:
            span += "–" + fmt_time(note.last, local)
        print(f"{indent}[{note.count}×] {note.level:<9} {span}  {note.head}")
        for body_line in note.body:
            print(f"{indent}      {body_line}")
    if len(notes) > limit:
        print(f"{indent}… {len(notes) - limit} more distinct message(s)")


def render(report: Report, args: argparse.Namespace) -> None:
    local = not args.utc
    first, last = report.span
    t = report.totals
    tz = "local" if local else "UTC"
    window_fmt = "%m-%d %H:%M"
    print(
        f"Gateway errors {fmt_time(first, local)} → {fmt_time(last, local)} ({tz}): "
        f"{t['responses']} responses, {t['failed requests']} failed, "
        f"{t['recovered requests']} recovered after retry\n"
    )
    groups = [g for g in report.groups if args.recovered or "(recovered)" not in g.code]
    if not groups:
        print("No failed requests in this window.\n")
    else:
        rows = []
        for n, g in enumerate(groups, 1):
            win = g.window.astimezone() if local else g.window
            rows.append([
                f"#{n}",
                win.strftime(window_fmt),
                short(g.user, 24),
                short(g.model, 40),
                short(g.deployment, 28),
                g.code,
                str(len(g.requests)),
                str(g.attempts),
                short(g.reasons.most_common(1)[0][0] if g.reasons else "-", 60),
            ])  # fmt: skip
        print_table(
            rows,
            [
                "",
                "WINDOW",
                "USER",
                "MODEL/PATH",
                "DEPLOYMENT",
                "CODE",
                "REQS",
                "ATTEMPTS",
                "TOP REASON",
            ],
        )

        print("\n" + "=" * 100)
        for n, g in enumerate(groups[: args.max_groups], 1):
            print(
                f"\n#{n}  {g.code}  ×{len(g.requests)}  user={g.user}  model={g.model}  "
                f"deployment={g.deployment}"
            )
            times = sorted(r.time for r in g.requests if r.time)
            if times:
                print(
                    f"    seen {fmt_time(times[0], local)}–{fmt_time(times[-1], local)}"
                    f" on {', '.join(sorted({r.container for r in g.requests}))}"
                )
            sample = g.requests[-1]
            extra = ""
            if sample.response:
                extra = (
                    f"  ({sample.response.get('method')} {sample.response.get('path')})"
                )
            print(f"    sample request_id {sample.request_id}{extra}")
            print("    reasons:")
            for reason, count in g.reasons.most_common(args.max_notes):
                print(f"      [{count}×] {reason}")
            notes = g.notes.sorted()
            if notes:
                print("    gateway logs:")
                print_notes(notes, args.max_notes, local, indent="      ")
        if len(groups) > args.max_groups:
            print(
                f"\n… {len(groups) - args.max_groups} more group(s); raise --max-groups to see them"
            )

    other = report.other.sorted()
    if other:
        print("\n" + "=" * 100)
        print("\nOther warnings/errors (not tied to a failed request):")
        print_notes(other, args.max_notes * 2, local)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--since", default="5m", help="docker logs --since (default 5m)"
    )
    parser.add_argument(
        "--service", default="inference-gateway", help="Compose service name"
    )
    parser.add_argument(
        "--project", help="Compose project name, needed only if several match"
    )
    parser.add_argument(
        "--input", help="read saved `docker compose logs` output (- for stdin)"
    )
    parser.add_argument(
        "--bucket", type=int, default=5, help="window size in minutes (default 5)"
    )
    parser.add_argument("--min-status", type=int, default=400)
    parser.add_argument(
        "--ignore-status", default="", help="comma-separated codes, e.g. 404,401"
    )
    parser.add_argument(
        "--no-recovered",
        dest="recovered",
        action="store_false",
        help="hide requests that succeeded after a failed attempt",
    )
    parser.add_argument("--max-groups", type=int, default=15)
    parser.add_argument(
        "--max-notes", type=int, default=6, help="distinct logs/reasons per group"
    )
    parser.add_argument(
        "--utc", action="store_true", help="print times in UTC (default local)"
    )
    args = parser.parse_args()

    if args.input == "-":
        raw: Iterable[str] = sys.stdin
    elif args.input:
        raw = open(args.input, encoding="utf-8", errors="replace")
    else:
        raw = read_docker_logs(args.service, args.project, args.since)
    ignore = {int(s) for s in args.ignore_status.split(",") if s.strip()}
    report = analyze(
        parse_lines(raw, args.service), args.bucket, args.min_status, ignore
    )
    render(report, args)


if __name__ == "__main__":
    main()
