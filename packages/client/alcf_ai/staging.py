"""
Data staging: move inputs into (and results out of) your staging area, the
per-user directory the gateway provisions on its Globus data-staging collection.

Every mover takes the same shape: name a Globus collection to transfer to or
from it with Globus Transfer, or leave it out to move files between this
machine and the staging area directly over HTTPS.
"""

import logging
import time
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any

from first_common.errors import ServiceUnavailable
from first_common.schema.endpoints.staging import StagingArea

from ._http import raise_for_status
from .transfer import (
    StagingHttps,
    TransferResult,
    https_download,
    https_upload,
    run_globus_transfer,
)

if TYPE_CHECKING:
    from .client import InferenceClient

logger = logging.getLogger(__name__)

# Where the staging collection is mounted, as seen from the clusters:
STAGING_COLLECTION_ROOT = "/eagle/IRIBeta/inference_data_staging/"

# Attempts at provisioning the staging area while Globus is briefly unreachable
# (the gateway answers 503 with Retry-After), and the longest wait between them.
PROVISION_ATTEMPTS = 4
PROVISION_MAX_DELAY_SEC = 30


class StagingAPI:
    def __init__(self, client: "InferenceClient") -> None:
        self._client = client
        self._staging_area: StagingArea | None = None
        self._https: StagingHttps | None = None

    def ensure_staging_area(self) -> StagingArea:
        """
        Idempotently create (and cache) the caller's staging area, retrying
        while the gateway reports Globus as temporarily unreachable.
        """
        if self._staging_area is not None:
            return self._staging_area
        for attempt in range(1, PROVISION_ATTEMPTS + 1):
            resp = self._client.put("/data/v1/staging")
            try:
                raise_for_status(resp)
            except ServiceUnavailable as exc:
                # Only a 503 with Retry-After is transient; one without it
                # (e.g. staging not configured on this gateway) is final.
                if exc.retry_after_sec is None or attempt == PROVISION_ATTEMPTS:
                    raise
                delay = min(exc.retry_after_sec, PROVISION_MAX_DELAY_SEC)
                logger.warning(f"{exc}; retrying in {delay}s")
                time.sleep(delay)
                continue
            self._staging_area = StagingArea.model_validate(resp.json())
            return self._staging_area
        raise AssertionError("unreachable")

    def _area(self) -> PurePosixPath:
        return PurePosixPath(self.ensure_staging_area().path)

    def _in_area(self, path: Path | str) -> PurePosixPath:
        rel = PurePosixPath(Path(path).as_posix())
        if rel.is_absolute() or ".." in rel.parts:
            raise ValueError(
                f"Staging paths are relative to your staging area; got {path}"
            )
        return self._area() / rel

    def _https_client(self) -> StagingHttps:
        if self._https is None:
            self._https = StagingHttps(self.ensure_staging_area().collection_id)
        return self._https

    @staticmethod
    def remote_path(result: TransferResult) -> str:
        """
        The filesystem path, as seen from the cluster, of data staged in by
        ``stage_in`` -- what task payloads such as SAM3's ``data_uri`` expect.
        """
        return STAGING_COLLECTION_ROOT + result.destination_path.lstrip("/")

    def stage_in(
        self,
        src: Path,
        dst: Path,
        *,
        from_collection_id: str | None = None,
        recursive: bool = False,
    ) -> TransferResult:
        """
        Copy ``src`` into the staging area at the relative path ``dst``.

        - With ``from_collection_id``: a Globus Transfer, where ``src`` is the
          path on that collection.
        - Without it: an HTTPS upload of the local file or directory ``src``.

        Directories need ``recursive=True``; their contents land in ``dst``.
        """
        dst_path = self._in_area(dst)

        if from_collection_id is not None:
            return run_globus_transfer(
                source_collection_id=from_collection_id,
                source_path=Path(src).as_posix(),
                destination_collection_id=self.ensure_staging_area().collection_id,
                destination_path=dst_path.as_posix(),
                recursive=recursive,
            )

        return https_upload(
            self._https_client(),
            Path(src).expanduser().resolve(),
            dst_path,
            area=self._area(),
            recursive=recursive,
        )

    def stage_out(
        self,
        src: Path,
        dst: Path,
        *,
        to_collection_id: str | None = None,
        recursive: bool = False,
    ) -> TransferResult:
        """
        Copy ``src`` (relative to the staging area) out to ``dst``.

        - With ``to_collection_id``: a Globus Transfer, where ``dst`` is the
          path on that collection.
        - Without it: an HTTPS download to the local path ``dst``.

        Directories need ``recursive=True``; their contents land in ``dst``.
        """
        src_path = self._in_area(src)

        if to_collection_id is not None:
            return run_globus_transfer(
                source_collection_id=self.ensure_staging_area().collection_id,
                source_path=src_path.as_posix(),
                destination_collection_id=to_collection_id,
                destination_path=Path(dst).as_posix(),
                recursive=recursive,
            )

        return https_download(
            self._https_client(),
            src_path,
            Path(dst).expanduser().resolve(),
            recursive=recursive,
        )

    def ls(self, path: Path | str = ".") -> list[dict[str, Any]]:
        """List a directory of the staging area (``name``, ``type``, ``size``, ...)."""
        rel = self._in_area(path)
        return self._https_client().ls(rel)
