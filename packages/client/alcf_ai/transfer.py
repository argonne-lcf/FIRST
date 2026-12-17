"""
Movers for the inference data-staging collection: Globus Transfer between it
and another collection, or direct HTTPS upload/download from this machine.
"""

import logging
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path, PurePosixPath
from time import perf_counter
from typing import Any, Callable, Iterator, TypeVar

import globus_sdk
import httpx
from alcf_tokens.auth import get_https_authorizer, get_transfer_authorizer

from ._http import raise_for_status

logger = logging.getLogger(__name__)

# inference_data_staging Globus Guest Collection:
STAGING_COLLECTION_ID = "96c7390b-a3e8-4dd4-a327-1af7d143283e"

# Files moved in parallel by an HTTPS directory upload or download.
HTTPS_CONCURRENCY = 8

# Attempts at a Transfer API call on the staging collection while Globus
# reports it unreachable (a 5xx such as 502 EndpointError), and the pause between.
GLOBUS_ATTEMPTS = 3
GLOBUS_RETRY_DELAY_SEC = 5

T = TypeVar("T")


def _retry_transient(call: Callable[[], T]) -> T:
    """Run a Transfer API call, retrying a Globus 5xx or network failure."""
    for attempt in range(1, GLOBUS_ATTEMPTS + 1):
        try:
            return call()
        except (globus_sdk.GlobusAPIError, globus_sdk.NetworkError) as exc:
            transient = not isinstance(exc, globus_sdk.GlobusAPIError) or (
                exc.http_status >= 500 and "exists" not in str(exc.code).lower()
            )
            if not transient or attempt == GLOBUS_ATTEMPTS:
                raise
            logger.warning(
                f"Globus could not reach the staging collection; retrying in "
                f"{GLOBUS_RETRY_DELAY_SEC}s ({attempt}/{GLOBUS_ATTEMPTS})"
            )
            time.sleep(GLOBUS_RETRY_DELAY_SEC)
    raise AssertionError("unreachable")


class TransferError(Exception):
    """Transfer task failed."""


class TransferTimeout(TransferError):
    """Transfer task did not complete within the allowed time."""


@dataclass
class TransferResult:
    elapsed_seconds: float
    source_path: str
    destination_collection_id: str
    destination_path: str
    task_id: str | None = None
    bytes_transferred: int | None = None
    effective_gbps: float | None = None
    source_collection_id: str | None = None


def run_globus_transfer(
    source_collection_id: str,
    source_path: str,
    destination_collection_id: str,
    destination_path: str,
    *,
    recursive: bool = False,
    timeout: int = 300,
    polling_interval: int = 5,
    verify_checksum: bool = False,
) -> TransferResult:
    """
    Submit a Globus Transfer task and block until it completes.

    Set ``recursive=True`` when ``source_path`` is a directory, to transfer the
    entire directory tree.
    """
    auth_collection_id = (
        source_collection_id
        if source_collection_id != STAGING_COLLECTION_ID
        else destination_collection_id
    )
    auth = get_transfer_authorizer([auth_collection_id])
    tc = globus_sdk.TransferClient(authorizer=auth)

    tdata = globus_sdk.TransferData(
        source_endpoint=source_collection_id,
        destination_endpoint=destination_collection_id,
        label=f"transfer {source_path}",
        verify_checksum=verify_checksum,
    )
    tdata.add_item(source_path, destination_path, recursive=recursive)

    submit_result = tc.submit_transfer(tdata)
    task_id = submit_result["task_id"]

    completed = tc.task_wait(
        task_id,
        timeout=timeout,
        polling_interval=max(1, polling_interval),
    )

    task = tc.get_task(task_id)
    status = task["status"]

    if not completed:
        raise TransferTimeout(f"Task {task_id} still {status} after {timeout}s")

    if status == "FAILED":
        fatal = task.get("fatal_error") or {}
        raise TransferError(
            f"Task {task_id} failed: "
            f"{fatal.get('description', task.get('nice_status', 'unknown error'))}"
        )

    if status != "SUCCEEDED":
        raise TransferError(f"Task {task_id} ended with unexpected status: {status}")

    bytes_transferred = task["bytes_transferred"]
    effective_bps = task.get("effective_bytes_per_second", 0)
    effective_gbps = effective_bps / 1e9

    request_time = datetime.fromisoformat(task["request_time"])
    completion_time = datetime.fromisoformat(task["completion_time"])
    elapsed = (completion_time - request_time).total_seconds()

    return TransferResult(
        task_id=task_id,
        bytes_transferred=bytes_transferred,
        elapsed_seconds=elapsed,
        effective_gbps=effective_gbps,
        source_collection_id=source_collection_id,
        source_path=source_path,
        destination_collection_id=destination_collection_id,
        destination_path=destination_path,
    )


class StagingHttps:
    """
    Direct HTTPS access to the staging collection, for users without a Globus
    endpoint of their own.  Files move with HTTPS PUT/GET; directories are
    created and listed through the Transfer API, all as the logged-in user.
    Requires ``<collection>:https`` at login.
    """

    def __init__(self, collection_id: str = STAGING_COLLECTION_ID) -> None:
        self.collection_id = collection_id
        self._tc = globus_sdk.TransferClient(
            authorizer=get_transfer_authorizer([f"{collection_id}:https"])
        )
        self._https = get_https_authorizer(collection_id)
        self._server = _retry_transient(
            lambda: self._tc.get_endpoint(collection_id)["https_server"]
        )
        self._http = httpx.Client(timeout=httpx.Timeout(30.0, read=None))

    def _url(self, remote: PurePosixPath) -> str:
        return f"{self._server}/{remote.as_posix().lstrip('/')}"

    def _headers(self) -> dict[str, str]:
        return {"Authorization": str(self._https.get_authorization_header())}

    def mkdir(self, remote: PurePosixPath) -> None:
        """Create ``remote`` (one level); an existing directory is fine."""
        try:
            _retry_transient(
                lambda: self._tc.operation_mkdir(self.collection_id, remote.as_posix())
            )
        except globus_sdk.TransferAPIError as exc:
            if "exists" not in f"{exc.code} {exc.message}".lower():
                raise

    def makedirs(self, remote: PurePosixPath, under: PurePosixPath) -> None:
        """Create ``remote`` and any missing parents below ``under``."""
        for part in reversed([remote, *remote.parents]):
            if part != under and part.is_relative_to(under):
                self.mkdir(part)

    def ls(self, remote: PurePosixPath) -> list[dict[str, Any]]:
        """Entries (``name``, ``type``, ``size``, ...) of the directory ``remote``."""
        return _retry_transient(
            lambda: [
                dict(entry)
                for entry in self._tc.operation_ls(
                    self.collection_id, path=remote.as_posix()
                )
            ]
        )

    def walk(self, remote: PurePosixPath) -> Iterator[PurePosixPath]:
        """Every file under the directory ``remote``, relative to it."""
        for entry in self.ls(remote):
            name = PurePosixPath(entry["name"])
            if entry["type"] == "dir":
                yield from (name / sub for sub in self.walk(remote / name))
            else:
                yield name

    def put(self, local: Path, remote: PurePosixPath) -> int:
        """Upload one file; returns its size in bytes."""
        with open(local, "rb") as f:
            r = self._http.put(self._url(remote), content=f, headers=self._headers())
        raise_for_status(r)
        return local.stat().st_size

    def get(self, remote: PurePosixPath, local: Path) -> int:
        """Download one file; returns its size in bytes."""
        local.parent.mkdir(parents=True, exist_ok=True)
        size = 0
        with self._http.stream("GET", self._url(remote), headers=self._headers()) as r:
            if r.status_code >= 400:
                r.read()
                raise_for_status(r)
            with open(local, "wb") as f:
                for chunk in r.iter_bytes():
                    size += f.write(chunk)
        return size


def _https_result(
    start: float, nbytes: int, src: str, dst: str, *, upload: bool
) -> TransferResult:
    elapsed = perf_counter() - start
    return TransferResult(
        elapsed_seconds=elapsed,
        bytes_transferred=nbytes,
        effective_gbps=nbytes / elapsed / 1e9 if elapsed > 0 else None,
        source_collection_id="local" if upload else STAGING_COLLECTION_ID,
        source_path=src,
        destination_collection_id=STAGING_COLLECTION_ID if upload else "local",
        destination_path=dst,
    )


def https_upload(
    https: StagingHttps,
    local: Path,
    remote: PurePosixPath,
    *,
    area: PurePosixPath,
    recursive: bool = False,
) -> TransferResult:
    """
    Upload the file (or, with ``recursive``, the directory tree) ``local`` to
    ``remote`` inside the staging ``area``, creating missing directories.
    """
    start = perf_counter()
    if local.is_dir():
        if not recursive:
            raise ValueError(f"{local} is a directory; pass recursive=True")
        https.makedirs(remote, area)
        for d in sorted(p for p in local.rglob("*") if p.is_dir()):
            https.mkdir(remote / d.relative_to(local).as_posix())
        files = sorted(p for p in local.rglob("*") if p.is_file())
        with ThreadPoolExecutor(max_workers=HTTPS_CONCURRENCY) as pool:
            nbytes = sum(
                pool.map(
                    lambda p: https.put(p, remote / p.relative_to(local).as_posix()),
                    files,
                )
            )
    elif local.is_file():
        https.makedirs(remote.parent, area)
        nbytes = https.put(local, remote)
    else:
        raise FileNotFoundError(f"{local} is not a local file or directory")
    return _https_result(
        start, nbytes, local.as_posix(), remote.as_posix(), upload=True
    )


def https_download(
    https: StagingHttps,
    remote: PurePosixPath,
    local: Path,
    *,
    recursive: bool = False,
) -> TransferResult:
    """
    Download the file (or, with ``recursive``, the directory tree) ``remote``
    to ``local``.
    """
    start = perf_counter()
    if recursive:
        files = list(https.walk(remote))
        local.mkdir(parents=True, exist_ok=True)
        with ThreadPoolExecutor(max_workers=HTTPS_CONCURRENCY) as pool:
            nbytes = sum(pool.map(lambda f: https.get(remote / f, local / f), files))
    else:
        nbytes = https.get(remote, local)
    return _https_result(
        start, nbytes, remote.as_posix(), local.as_posix(), upload=False
    )
