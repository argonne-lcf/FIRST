"""Structured JSONL log events emitted at their source during a request.

Three events, correlated by one ``request_id`` (a UUID generated in the ASGI
middleware and stored in a contextvar):

* :class:`RequestLog`   — emitted in ``get_auth_user``; failed auth carries metadata only.
* :class:`ResponseLog`  — emitted in the ASGI middleware after the response is sent.
  It is the request's one-row summary: it repeats the request line, the client
  address, the authenticated user and the final inference attempt, so analytics
  can read one row per request without correlating the other two events.
* :class:`InferenceLog` — emitted in ``InferenceService`` per inference attempt.

Each event's ``emit()`` writes one lean JSONL line (non-blocking, via the
QueueHandler). When a body is large (>= ``INLINE_BODY_LIMIT`` bytes) it is not
inlined: if a ``storage_dir`` is given, the full raw bytes are written to a
date-partitioned file under it on a worker thread (fire-and-forget), and the
JSONL line carries ``body=None`` + ``body_stored=True``. Without a
``storage_dir`` the large body is dropped.

``body=None`` + ``body_stored=False`` therefore means the body was not captured
(the event carried none, or it was too large to inline with nowhere to spill);
an empty body is ``body=""``. Only inference traffic spills to disk.
"""

import asyncio
import os
import uuid
from datetime import datetime, timezone
from logging import getLogger
from pathlib import Path
from typing import ClassVar, Literal

import anyio
from pydantic import BaseModel, Field

logger = getLogger(__name__)

# Bodies smaller than this are inlined in the JSONL line; larger ones are
# written to a separate on-disk file correlated by request_id.
INLINE_BODY_LIMIT = 2000

InferenceOutcome = Literal[
    "success",  # backend returned a usable response
    "upstream_error",  # backend failed: 5xx, connection failure, timeout, bad body
    "upstream_rejected",  # backend returned a non-retryable 4xx
    "admission_rejected",  # request never dispatched (admission control refused)
    "gateway_error",  # the gateway itself failed while handling the attempt (a bug)
]


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


# Keep a strong reference to in-flight file-write tasks so they aren't GC'd
# before completion
_background_tasks: set[asyncio.Task[None]] = set()


def _on_write_done(task: asyncio.Task[None]) -> None:
    _background_tasks.discard(task)
    if task.cancelled():
        return
    if exc := task.exception():
        logger.error("Structured-log body write failed", exc_info=exc)


def _mkdir_owner_only(directory: Path) -> None:
    """Create ``directory`` and its missing parents, each mode 0700.

    ``Path.mkdir(mode=..., parents=True)`` applies the mode to the leaf only.
    """
    if directory.is_dir():
        return
    _mkdir_owner_only(directory.parent)
    try:
        directory.mkdir(mode=0o700)
    except FileExistsError:
        pass  # another writer created it first
    else:
        directory.chmod(0o700)  # whatever the umask


async def _write_body_file(path: Path, raw: bytes | bytearray) -> None:
    """Write ``raw`` to ``path`` on a worker thread.  Creates the date-partition
    directory on first write.
    """

    def _write() -> None:
        _mkdir_owner_only(path.parent)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "wb") as f:
            f.write(raw)

    await anyio.to_thread.run_sync(_write)


def _store_body(
    raw: bytes | bytearray,
    subdir: str,
    request_id: str,
    timestamp: datetime,
    storage_dir: Path | None,
) -> tuple[str | None, bool]:
    """Apply the inline-vs-file decision.

    Small bodies are decoded and returned inline. Large bodies are scheduled for
    a fire-and-forget threaded write to
    ``{storage_dir}/{subdir}/YYYY/MM/DD/{request_id}.json`` (UTC date from
    ``timestamp``) and returned as ``(None, True)``, or dropped as
    ``(None, False)`` when there is no ``storage_dir``.
    """
    if len(raw) < INLINE_BODY_LIMIT:
        return raw.decode(errors="replace"), False
    if storage_dir is None:
        return None, False

    path = storage_dir / subdir / timestamp.strftime("%Y/%m/%d") / f"{request_id}.json"
    task = asyncio.create_task(_write_body_file(path, raw))
    _background_tasks.add(task)
    task.add_done_callback(_on_write_done)
    return None, True


class _StructuredLog(BaseModel):
    """Base for the three structured events: carries the shared correlation id,
    timestamp, and lean-JSONL emit + large-body persistence logic."""

    # Subdirectory under storage_dir for large-body files ("large-requests" or
    # "large-responses"). Empty for events that never spill a body.
    _body_subdir: ClassVar[str] = ""

    # Unique per *emitted event* (never reused across retries or event types).
    # This is the delivery-dedup key: at-least-once redelivery of the same line
    # carries the same event_id and collapses downstream, while two genuinely
    # distinct events (e.g. two retry attempts) keep two ids and both survive.
    # Contrast request_id, the correlation key, which is deliberately shared.
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    stream: str
    request_id: str
    timestamp: datetime = Field(default_factory=_utc_now)
    body: str | None = None
    body_stored: bool = False

    def emit(
        self, raw_body: bytes | bytearray | None = None, storage_dir: Path | None = None
    ) -> None:
        """Emit the lean JSONL line; persist a large body to disk if needed.

        ``raw_body`` is the captured body bytes for this event (or ``None`` when
        the event carries no body). ``storage_dir`` is where a large body is
        spilled; pass ``None`` to inline small bodies only and drop large ones.
        """
        if raw_body is not None:
            self.body, self.body_stored = _store_body(
                raw_body,
                self._body_subdir,
                self.request_id,
                self.timestamp,
                storage_dir,
            )
        logger.info(self.stream, extra=self.model_dump(mode="json"))


class RequestLog(_StructuredLog):
    """An HTTP auth attempt; rejected requests carry metadata only, never a body."""

    _body_subdir: ClassVar[str] = "large-requests"

    stream: Literal["request"] = "request"

    user_id: str | None = None
    user_name: str | None = None
    username: str | None = None
    user_group_uuids: list[str] | None = None
    authorized_group_uuids: str | None = None
    idp_id: str | None = None
    idp_name: str | None = None
    auth_service: str | None = None

    method: str
    path: str
    origin_ip: str | None
    content_length: int | None


class ResponseLog(_StructuredLog):
    """An HTTP response was sent (emitted in the ASGI middleware). Carries only
    small error bodies; never spills to disk (inference content is carried by
    :class:`InferenceLog`).

    Also the request's summary row: one per request, with the request line,
    client address, authenticated user and -- when the request reached
    ``InferenceService`` -- the fields of its *final* :class:`InferenceLog`
    (same names, so they land in the same analytics columns). ``attempt`` is
    then the number of attempts made. The inference fields are ``None`` for a
    request that never attempted an inference."""

    stream: Literal["response"] = "response"

    status_code: int
    duration_ms: float
    streaming: bool

    # The request line and client address (see ``origin_ip_from_scope``).
    method: str | None = None
    path: str | None = None
    origin_ip: str | None = None

    # True once authentication ran (a RequestLog was emitted for this
    # request_id), whether or not it succeeded; user_id is set on success.
    auth_attempted: bool = False
    user_id: str | None = None

    # Copied from the request's last InferenceLog.
    endpoint: str | None = None
    model: str | None = None
    deployment: str | None = None
    cluster: str | None = None
    outcome: InferenceOutcome | None = None
    attempt: int | None = None
    latency_sec: float | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    total_tokens: int | None = None
    cache_read_tokens: int | None = None
    cache_write_tokens: int | None = None
    reasoning_tokens: int | None = None


class InferenceLog(_StructuredLog):
    """One *attempt* to serve an inference against a backend (emitted in
    InferenceService). Emitted for every attempt — success, retry, or terminal
    failure — so a single request_id may carry several InferenceLogs. Carries
    the response *content* for success cases.

    A request's logical result is the roll-up of its attempts by request_id:
    ``success`` if any attempt succeeded, else the last attempt's outcome. Token
    usage is taken from the successful attempt (failed attempts report what they
    can, usually nothing)."""

    _body_subdir: ClassVar[str] = "large-responses"

    stream: Literal["inference"] = "inference"

    # Denormalized from the request's auth context
    user_id: str

    endpoint: str
    model: str
    # The routing target.  None on ``admission_rejected`` attempts, which are
    # refused before a backend is chosen (``deployment`` is still set when the
    # request was pinned to one).
    deployment: str | None = None
    cluster: str | None = None
    backend_id: str | None = None
    backend_model_url: str | None = None

    # Per-attempt result. ``attempt`` is 1-based within this request_id;
    # ``error`` carries the failure summary for non-success outcomes (for
    # ``admission_rejected``, a reason code such as ``quota:user_tpm``).
    outcome: InferenceOutcome = "success"
    attempt: int = 1
    error: str | None = None
    latency_sec: float

    input_tokens: int | None
    output_tokens: int | None
    total_tokens: int | None
    cache_read_tokens: int | None
    cache_write_tokens: int | None
    reasoning_tokens: int | None

    # Preflight estimate admission reserved against the user's TPM bucket
    estimated_tokens: int | None = None
    est_chars_per_token: float | None = None
    est_output_tokens: float | None = None
    input_chars: int | None = None
    input_images: int | None = None

    # Sticky-session outcome of this attempt's admission: off|new|hit|repinned.
    # None on attempts that were not admitted.
    sticky: str | None = None
