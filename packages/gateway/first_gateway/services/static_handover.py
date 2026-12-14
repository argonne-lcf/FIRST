"""Explicit, resumable StaticDeployment handover and drain operations.

All routing mutations use the ordinary non-pruning plan/apply API. This service
never manages model leases, Redis sticky sessions, processes or reservations.
"""

from __future__ import annotations

import json
import os
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal, Protocol
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field

from first_common.errors import InvalidSpecError
from first_common.schema.resources.config_version import ConfigVersion
from first_common.schema.resources.plan_apply import (
    LiveManifests,
    ResourceChangePlan,
    ResourceManifest,
)
from first_common.schema.resources.read import (
    ModelSummary,
    StaticDeploymentDetail,
)
from first_common.schema.resources.spec import StaticDeploymentSpec
from first_common.schema.types import HealthCheckResult, ResourceName


class HandoverError(InvalidSpecError):
    """A fail-closed identity, catalog, qualification or settlement error."""


class GatewayActivity(BaseModel):
    """One local NGINX observation, independent of distributed Redis counts."""

    model_config = ConfigDict(extra="forbid")

    active_requests: int = Field(ge=0)
    active_streams: int = Field(ge=0)
    tracker_generation: int = Field(ge=0)
    tracker_up: bool
    observed_at: datetime


class GatewayObserver(Protocol):
    def activity(self, deployment: StaticDeploymentDetail) -> GatewayActivity: ...


class Catalog(Protocol):
    def manifests(self) -> LiveManifests: ...

    def static_deployments(self) -> list[StaticDeploymentDetail]: ...

    def models(self) -> list[ModelSummary]: ...

    def plan(
        self, resources: list[ResourceManifest], prune: bool = True
    ) -> ResourceChangePlan: ...

    def apply(
        self,
        resources: list[ResourceManifest],
        approved_plan: ResourceChangePlan,
        prune: bool = True,
    ) -> ConfigVersion | None: ...

    def fresh_health(self, name: str, expected_uid: int) -> bool: ...


class HandoverPair(BaseModel):
    model_config = ConfigDict(extra="forbid")

    source: str
    source_uid: int
    destination: str | None = None
    destination_uid: int | None = None
    model: str
    previous_source_weight: int = Field(ge=0)
    destination_weight: int = Field(ge=0)


class HandoverRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1] = 1
    phase: Literal["activated", "withdrawn", "drained", "resumed"]
    pairs: list[HandoverPair] = Field(max_length=128)
    activation_version: int | None = None
    withdrawal_version: int | None = None
    resume_version: int | None = None
    observed_inflight: dict[str, int] = {}
    observed_activity: dict[str, int] = {}


@dataclass(frozen=True)
class Snapshot:
    version: int
    resources: list[ResourceManifest]
    deployments: list[StaticDeploymentDetail]
    models: list[ModelSummary]


def _url_origin(url: str) -> tuple[str, str | None, int | None]:
    parsed = urlsplit(url)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username is not None:
        raise HandoverError(
            "StaticDeployment endpoints must be credentialess HTTPS URLs"
        )
    return parsed.scheme, parsed.hostname.casefold(), parsed.port


def _weight(deployment: StaticDeploymentDetail) -> int:
    return deployment.router_params.weight


class StaticHandover:
    """One command-scoped handover controller; not a persistent scheduler worker."""

    def __init__(
        self,
        catalog: Catalog,
        *,
        observer: GatewayObserver | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.catalog = catalog
        self.observer = observer
        self.monotonic = monotonic
        self.sleep = sleep

    def snapshot(self, expected_version: int) -> Snapshot:
        live = self.catalog.manifests()
        version = live.config_version
        if version != expected_version:
            raise HandoverError(
                f"stale expected catalog version {expected_version}; actual is {version}"
            )
        deployments = self.catalog.static_deployments()
        names = [d.name for d in deployments]
        uids = [d.uid for d in deployments]
        if len(names) != len(set(names)) or len(uids) != len(set(uids)):
            raise HandoverError("duplicate StaticDeployment names or UIDs")
        by_name: dict[ResourceName, ResourceManifest] = {
            r.name: r for r in live.resources
        }
        for deployment in deployments:
            persisted = by_name.get(ResourceName(deployment.name))
            if persisted is None or persisted.kind != "StaticDeployment":
                raise HandoverError(f"missing manifest for {deployment.name}")
            if persisted.spec != deployment:
                raise HandoverError(
                    f"catalog views disagree for {deployment.name}; refresh again"
                )
        return Snapshot(version, live.resources, deployments, self.catalog.models())

    @staticmethod
    def _one(snapshot: Snapshot, name: str) -> StaticDeploymentDetail:
        matching = [d for d in snapshot.deployments if d.name == name]
        if len(matching) != 1:
            raise HandoverError(f"expected one unique StaticDeployment {name!r}")
        return matching[0]

    @staticmethod
    def _check_pair(
        source: StaticDeploymentDetail, destination: StaticDeploymentDetail | None
    ) -> None:
        if source.health == HealthCheckResult.unknown:
            raise HandoverError(f"source health is unknown: {source.name}")
        if destination is None:
            return
        if source.uid == destination.uid or source.name == destination.name:
            raise HandoverError("source and destination identities must be distinct")
        for field in ("model_name", "cluster_name", "upstream_model_name"):
            if getattr(source, field) != getattr(destination, field):
                raise HandoverError(
                    f"handover identity mismatch on {field} for {source.name}"
                )
        if source.mtls != destination.mtls:
            raise HandoverError("destination mTLS configuration differs from source")
        for field in (
            "api_key",
            "upstream_affinity",
            "prometheus_metrics_path",
            "prometheus_scrape_interval_sec",
        ):
            if getattr(source, field) != getattr(destination, field):
                raise HandoverError(f"destination serving/TLS policy mismatch: {field}")
        if _url_origin(source.api_url) == _url_origin(destination.api_url):
            raise HandoverError(
                "source and destination resolve to the same gateway origin"
            )
        for dep in (source, destination):
            _url_origin(dep.api_url)
            if dep.health == HealthCheckResult.unknown or not dep.health_check.url:
                raise HandoverError(f"unknown or missing health for {dep.name}")
        # max-concurrency belongs to the serving contract, not routing ownership.
        # Weight/cooldown can differ; concurrency must not silently change.
        for field in (
            "max_backend_concurrency",
            "cooldown_threshold",
            "cooldown_window_sec",
            "cooldown_bench_sec",
        ):
            if getattr(source.router_params, field) != getattr(
                destination.router_params, field
            ):
                raise HandoverError(f"destination's {field} differs from source")

    @staticmethod
    def _required_destination(
        snapshot: Snapshot, pair: HandoverPair
    ) -> StaticDeploymentDetail:
        if pair.destination is None or pair.destination_uid is None:
            raise HandoverError("handover record lacks destination identity")
        return StaticHandover._one(snapshot, pair.destination)

    @staticmethod
    def _model(snapshot: Snapshot, name: str) -> ModelSummary:
        matching = [m for m in snapshot.models if m.name == name]
        if len(matching) != 1:
            raise HandoverError(f"expected one unique model {name!r}")
        return matching[0]

    def _has_other_capacity(
        self, snapshot: Snapshot, model: str, withdrawing: set[str]
    ) -> bool:
        summary = self._model(snapshot, model)
        for dep in summary.static_deployments:
            if (
                dep.name not in withdrawing
                and dep.router_params.weight > 0
                and dep.health == HealthCheckResult.healthy
            ):
                return True
        return any(
            dep.name not in withdrawing
            and dep.router_params.weight > 0
            and dep.state == "healthy"
            for dep in summary.pilot_deployments
        )

    def _check_remaining_capacity(
        self,
        snapshot: Snapshot,
        pairs: list[HandoverPair],
        *,
        force: bool,
    ) -> None:
        for pair in pairs:
            if self._has_other_capacity(snapshot, pair.model, {pair.source}):
                continue
            if force:
                continue  # Only this particular capacity guard is overridable.
            raise HandoverError(
                f"{pair.model}: withdrawal would leave zero healthy serving replicas"
            )

    def _apply_weights(
        self,
        record: HandoverRecord,
        stage: Literal["activate", "withdraw", "resume"],
        expected_version: int,
        force_capacity: bool,
    ) -> int:
        """One authoritative all-pair catalog plan for this phase."""
        snapshot = self.snapshot(expected_version)
        changes: dict[str, int] = {}
        original: dict[str, int] = {}
        identities: dict[str, StaticDeploymentDetail] = {}
        for pair in record.pairs:
            source = self._one(snapshot, pair.source)
            destination = (
                self._one(snapshot, pair.destination) if pair.destination else None
            )
            for dep, name, uid in (
                (source, pair.source, pair.source_uid),
                (destination, pair.destination, pair.destination_uid),
            ):
                if dep is None:
                    continue
                if dep is not None and dep.uid != uid:
                    raise HandoverError(f"{name} UID changed; refusing stale ownership")
                _url_origin(dep.api_url)
                if dep is not None and name is not None:
                    identities[name] = dep
            if (
                destination is not None
                and destination.health != HealthCheckResult.healthy
            ):
                raise HandoverError(f"destination {pair.destination} is not healthy")
            if source.health == HealthCheckResult.unknown:
                raise HandoverError(f"source {pair.source} health is unknown")
            original[source.name] = _weight(source)
            if destination is not None:
                original[destination.name] = _weight(destination)
            changes[source.name] = (
                0 if stage == "withdraw" else pair.previous_source_weight
            )
            if destination is not None:
                changes[destination.name] = (
                    0 if stage == "resume" else pair.destination_weight
                )
            if changes[source.name] == 0:
                self._check_remaining_capacity(
                    snapshot,
                    [pair],
                    force=force_capacity,
                )
            expected_before = {
                "activate": (pair.previous_source_weight, 0),
                "withdraw": (pair.previous_source_weight, pair.destination_weight),
                "resume": (0, pair.destination_weight),
            }[stage]
            expected_after = (
                changes[source.name],
                changes[destination.name] if destination is not None else 0,
            )
            current = (
                original[source.name],
                original[destination.name] if destination is not None else 0,
            )
            if pair.destination is None:
                expected_before = (
                    original[source.name] if stage == "withdraw" else 0,
                    0,
                )
            if current not in (expected_before, expected_after):
                raise HandoverError(
                    f"weights changed independently for {source.name}; inspect before continuing"
                )
        resources: list[ResourceManifest] = []
        for name, weight in changes.items():
            if original[name] == weight:
                continue
            dep = identities[name]
            spec = StaticDeploymentSpec.model_validate(dep).model_copy(
                update={
                    "router_params": dep.router_params.model_copy(
                        update={"weight": weight}
                    )
                }
            )
            resources.append(
                ResourceManifest(kind="StaticDeployment", name=ResourceName(name), spec=spec)
            )
        if resources:
            plan = self.catalog.plan(resources, False)
            if plan.previous_version != expected_version:
                raise HandoverError("catalog changed while planning")
            if plan.to_add or plan.to_delete:
                raise HandoverError("handover plan must never add or delete resources")
            if {u.name for u in plan.to_update} != {r.name for r in resources}:
                raise HandoverError("handover plan contains unexpected resources")
            for patch in plan.to_update:
                if set(patch.patch) != {"router_params"}:
                    raise HandoverError(
                        "handover permits only declarative router weight changes"
                    )
                old = patch.patch["router_params"].old
                new = patch.patch["router_params"].new
                differing = {key for key in old if old[key] != new[key]}
                if differing != {"weight"}:
                    raise HandoverError("handover permits only router weight changes")
            version = self.catalog.apply(resources, plan, False)
            if version is None:
                raise HandoverError("unexpected empty apply result during handover")
            observed = self.snapshot(version.uid)
            for pair in record.pairs:
                if _weight(self._one(observed, pair.source)) != changes[pair.source]:
                    raise HandoverError("applied source weight was not observed")
                if (
                    pair.destination
                    and _weight(self._one(observed, pair.destination))
                    != changes[pair.destination]
                ):
                    raise HandoverError("applied destination weight was not observed")
            return version.uid
        # Recovery after an applied commit whose response was lost is safe only
        # when every observed weight already equals its exact desired value.
        return expected_version

    def handover(
        self,
        pairs: Mapping[str, str],
        *,
        expected_version: int,
        execute: bool,
        record_path: Path,
        force_capacity: bool = False,
        validation: Path | None = None,
        timeout_sec: float = 600,
    ) -> HandoverRecord:
        if not pairs or len(set(pairs.values())) != len(pairs):
            raise HandoverError("source/destination pairs must be non-empty and unique")
        record = (
            self._read_record(record_path)
            if record_path.exists()
            else HandoverRecord(phase="activated", pairs=[])
        )
        snapshot = self.snapshot(expected_version)
        if not record.pairs:
            if len({self._one(snapshot, s).model_name for s in pairs}) != len(pairs):
                raise HandoverError(
                    "one pair per model is required for atomic handover"
                )
            for source_name, destination_name in pairs.items():
                source = self._one(snapshot, source_name)
                destination = self._one(snapshot, destination_name)
                self._check_pair(source, destination)
                if (
                    _weight(source) <= 0
                    or _weight(destination) != 0
                    or destination.health != HealthCheckResult.healthy
                ):
                    raise HandoverError(
                        "handover requires serving source and healthy standby"
                    )
                record.pairs.append(
                    HandoverPair(
                        source=source.name,
                        source_uid=source.uid,
                        destination=destination.name,
                        destination_uid=destination.uid,
                        model=source.model_name,
                        previous_source_weight=_weight(source),
                        destination_weight=_weight(source),
                    )
                )
        if {(p.source, p.destination) for p in record.pairs} != set(pairs.items()):
            raise HandoverError("record does not describe the requested pairs")
        for pair in record.pairs:
            source = self._one(snapshot, pair.source)
            destination = self._required_destination(snapshot, pair)
            if source.uid != pair.source_uid:
                raise HandoverError(
                    f"{pair.source} UID changed; refusing stale identity"
                )
            if destination is not None and destination.uid != pair.destination_uid:
                raise HandoverError(
                    f"{pair.destination} UID changed; refusing stale identity"
                )
            self._check_pair(source, destination)
        if record.phase == "drained":
            return record
        if record.phase == "resumed":
            raise HandoverError("a resumed handover is not being drained")
        if not execute:
            return record
        if record.phase == "activated":
            for pair in record.pairs:
                destination = self._required_destination(snapshot, pair)
                if not self.catalog.fresh_health(destination.name, destination.uid):
                    raise HandoverError(f"fresh health failed for {pair.destination}")
            if record.activation_version is None:
                self._save(record, record_path)
                record.activation_version = self._apply_weights(
                    record, "activate", expected_version, False
                )
                self._save(record, record_path)
                return record
            if validation is not None and record.withdrawal_version is None:
                self._verify_validation(validation, record)
                record.withdrawal_version = self._apply_weights(
                    record, "withdraw", expected_version, force_capacity
                )
                record.phase = "withdrawn"
                self._save(record, record_path)
            if validation is None and record.withdrawal_version is None:
                return record
        return self._settle(
            record,
            record.withdrawal_version or expected_version,
            timeout_sec,
            record_path,
            execute,
        )

    def drain(
        self,
        deployment: str,
        *,
        destination: str | None = None,
        expected_version: int,
        execute: bool,
        record_path: Path,
        force_capacity: bool = False,
        timeout_sec: float = 600,
    ) -> HandoverRecord:
        """Withdraw toward an already serving destination, or explicitly last."""
        record = (
            self._read_record(record_path)
            if record_path.exists()
            else HandoverRecord(phase="activated", pairs=[])
        )
        if not record.pairs:
            initial = self.snapshot(expected_version)
            source = self._one(initial, deployment)
            target = self._one(initial, destination) if destination else None
            self._check_pair(source, target)
            if _weight(source) <= 0 or (target is not None and _weight(target) <= 0):
                raise HandoverError("drain requires serving source and destination")
            pair = HandoverPair(
                source=source.name,
                source_uid=source.uid,
                destination=target.name if target else None,
                destination_uid=target.uid if target else None,
                model=source.model_name,
                previous_source_weight=_weight(source),
                destination_weight=_weight(target) if target else 0,
            )
            self._check_remaining_capacity(initial, [pair], force=force_capacity)
            record.pairs = [pair]
            if execute:
                self._save(record, record_path)
        if len(record.pairs) != 1 or record.pairs[0].source != deployment:
            raise HandoverError("record does not describe the requested drain")
        pair = record.pairs[0]
        if pair.destination != destination or record.phase not in (
            "activated",
            "withdrawn",
        ):
            raise HandoverError("drain phase or destination does not match the record")
        snapshot = self.snapshot(expected_version)
        source = self._one(snapshot, pair.source)
        target = self._one(snapshot, pair.destination) if pair.destination else None
        if source.uid != pair.source_uid or (
            target is not None and target.uid != pair.destination_uid
        ):
            raise HandoverError("drain identity changed; refresh the deployment UID")
        self._check_pair(source, target)
        if not execute:
            return record
        if (
            pair.destination
            and pair.destination_uid is not None
            and not self.catalog.fresh_health(pair.destination, pair.destination_uid)
        ):
            raise HandoverError("fresh destination health failed before drain")
        if record.withdrawal_version is None:
            self._check_remaining_capacity(snapshot, record.pairs, force=force_capacity)
            record.withdrawal_version = self._apply_weights(
                record, "withdraw", expected_version, force_capacity
            )
            record.phase = "withdrawn"
            self._save(record, record_path)
        return self._settle(
            record, record.withdrawal_version, timeout_sec, record_path, execute
        )

    def resume(
        self,
        record_path: Path,
        *,
        expected_version: int,
        execute: bool,
        force_capacity: bool = False,
    ) -> HandoverRecord:
        record = self._read_record(record_path)
        if record.phase not in ("withdrawn", "drained"):
            raise HandoverError("only a withdrawn or drained handover can be resumed")
        snapshot = self.snapshot(expected_version)
        for pair in record.pairs:
            dep = self._one(snapshot, pair.source)
            self._check_pair(
                dep, self._one(snapshot, pair.destination) if pair.destination else None
            )
            if dep.uid != pair.source_uid:
                raise HandoverError("source UID changed before resume")
            if dep.health != HealthCheckResult.healthy or _weight(dep) != 0:
                raise HandoverError(
                    "source must be independently healthy and weight zero"
                )
            if (
                execute
                and record.phase == "withdrawn"
                and not self.catalog.fresh_health(pair.source, pair.source_uid)
            ):
                raise HandoverError("fresh source health failed before resume")
        if not execute:
            return record
        if any(pair.previous_source_weight == 0 for pair in record.pairs):
            raise HandoverError(
                "cannot resume a deployment whose previous weight was zero"
            )
        record.resume_version = self._apply_weights(
            record, "resume", expected_version, force_capacity
        )
        record.phase = "resumed"
        self._save(record, record_path)
        return record

    def _settle(
        self,
        record: HandoverRecord,
        expected_version: int,
        timeout_sec: float,
        path: Path,
        execute: bool,
    ) -> HandoverRecord:
        if record.phase != "withdrawn" or not execute:
            return record
        if self.observer is None:
            raise HandoverError(
                "cannot drain without local gateway request/stream evidence"
            )
        deadline = self.monotonic() + timeout_sec
        while True:
            snapshot = self.snapshot(expected_version)
            pending: dict[str, int] = {}
            activity: dict[str, int] = {}
            for pair in record.pairs:
                source = self._one(snapshot, pair.source)
                if source.uid != pair.source_uid:
                    raise HandoverError("source UID changed while draining")
                if source.runtime.inflight < 0:
                    raise HandoverError("invalid negative distributed in-flight count")
                if source.runtime.inflight:
                    pending[source.name] = source.runtime.inflight
                    continue
                try:
                    seen = self.observer.activity(source)
                except Exception:
                    pending[source.name] = -1  # Unobservable is not zero.
                    continue
                age = (datetime.now(timezone.utc) - seen.observed_at).total_seconds()
                if (
                    not seen.tracker_up
                    or age < 0
                    or age > 15
                    or seen.active_requests < 0
                    or seen.active_streams > seen.active_requests
                ):
                    pending[source.name] = -1  # Unknown, never equivalent to zero.
                    continue
                activity[source.name] = seen.active_requests
                if seen.active_requests:
                    pending[source.name] = seen.active_requests
            record.observed_inflight = pending
            record.observed_activity = activity
            self._save(record, path)
            if not any(pending.values()):
                record.phase = "drained"
                self._save(record, path)
                return record
            if self.monotonic() >= deadline:
                # Return control without killing streams, deleting reservations,
                # flushing sticky sessions or changing the weight again.
                return record
            self.sleep(min(1.0, max(0.0, deadline - self.monotonic())))

    @staticmethod
    def _read_record(path: Path) -> HandoverRecord:
        try:
            if (
                not path.is_absolute()
                or path.is_symlink()
                or path.stat().st_uid != os.getuid()
                or path.stat().st_size > 262144
            ):
                raise HandoverError(
                    "handover record must be owner-controlled and bounded"
                )
            data = json.loads(
                path.read_text(encoding="utf-8"), parse_constant=HandoverError
            )
        except (OSError, ValueError) as exc:
            raise HandoverError("cannot read handover record") from exc
        record = HandoverRecord.model_validate(data)
        if len({p.destination for p in record.pairs}) != len(record.pairs):
            raise HandoverError("duplicate destinations in handover record")
        return record

    @staticmethod
    def _save(record: HandoverRecord, path: Path) -> None:
        if not path.is_absolute() or path.is_symlink():
            raise HandoverError("handover record must be a non-symlink absolute path")
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
        try:
            with temporary.open("x", encoding="utf-8") as handle:
                os.chmod(temporary, 0o600)
                handle.write(record.model_dump_json(indent=2) + "\n")
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)

    @staticmethod
    def _read_validation(path: Path) -> dict[str, object]:
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise HandoverError("cannot read public validation evidence") from exc
        if not isinstance(value, dict):
            raise HandoverError("public validation evidence must be a JSON object")
        return value

    @classmethod
    def _verify_validation(cls, path: Path, record: HandoverRecord) -> None:
        evidence = cls._read_validation(path)
        if (
            record.activation_version is None
            or evidence.get("activation_version") != record.activation_version
            or evidence.get("all_checks_passed") is not True
        ):
            raise HandoverError("public validation did not pass this activated catalog")
        selected = evidence.get("actual_destinations")
        if not isinstance(selected, list) or not selected:
            raise HandoverError(
                "public evidence must show actual destination selections"
            )
        expected = {(p.destination, p.destination_uid) for p in record.pairs}
        observed = {
            (x.get("name"), x.get("uid")) for x in selected if isinstance(x, dict)
        }
        if observed != expected:
            raise HandoverError(
                "actual destination selection does not cover every pair"
            )
