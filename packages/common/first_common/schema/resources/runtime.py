"""
High-churn runtime state (sourced from Redis).

We separate the runtime state and include it as a nested submodel of read
models, so that ORM/Redis data can be fetched indepdently and composed as
needed.
"""

from datetime import datetime
from typing import Literal, NamedTuple

from pydantic import BaseModel, Field

from ..pilot import NODE_MONITOR_INCARNATION_PATTERN, PilotResources

Severity = Literal["info", "warn", "crit"]
AlertGroup = Literal[
    "Clusters",
    "Deployments",
    "Pilot Jobs",
    "Pilot Replicas",
    "Infrastructure",
    "Other",
]


class BackendRuntime(BaseModel):
    inflight: int = 0
    cooldown_errors: int = 0


class ModelRuntime(BaseModel):
    total_inflight: int = 0
    capacity_rejects_total: int = 0
    last_capacity_reject: datetime | None = None


class RejectSample(NamedTuple):
    ts: datetime
    rejects_total: int


class ScaledownCandidate(NamedTuple):
    num_replicas: int
    starting_from: datetime


class AutoscalerModelRuntime(BaseModel):
    """Per-model autoscaler state (one Redis key per model)."""

    demand_ewma: float = 0.0
    reject_window: list[RejectSample] = []
    # keyed by deployment name — deployments scale independently
    scale_down_candidates: dict[str, list[ScaledownCandidate]] = {}


class PilotJobRuntime(BaseModel):
    resources: PilotResources = PilotResources(hosts=[])
    node_monitor_incarnation: str | None = Field(
        None,
        pattern=NODE_MONITOR_INCARNATION_PATTERN,
        exclude_if=lambda value: value is None,
    )


class StagedTransition(BaseModel):
    """
    A health status transition pending flush to Slack
    """

    key: str
    status: str  # target status being confirmed ("" == recovering to ok)
    severity: Severity = "crit"
    summary: str = ""
    display_name: str = ""
    recovery_hint: str = ""  # e.g. "5 reconcile failures" -> "recovered after ..."
    detail: str = ""  # full context (e.g. traceback), carried from the Observation
    group: AlertGroup = "Other"  # Slack category, carried from the Observation
    owner: str = ""  # check function that produced this, for recovery scoping
    debounce_s: float | None = None
    first_seen: datetime  # debounce timer start (reset when target changes)


class CommittedAlert(BaseModel):
    """
    A health status transition that has been flushed to Slack
    """

    key: str
    status: str
    severity: Severity = "crit"
    summary: str = ""  # latest human-readable detail (refreshed each tick)
    display_name: str = ""  # human-readable resource name
    recovery_hint: str = ""  # latest recovery context, e.g. "12 reconcile failures"
    detail: str = ""  # latest full context, e.g. a traceback (refreshed each tick)
    group: AlertGroup = "Other"
    owner: str = ""  # check function that owns this key
    debounce_s: float | None = None  # per-key debounce override, carried to recovery


class HealthAlertState(BaseModel):
    """Singleton Redis blob for the health alerter (one key, not per-resource)."""

    committed: dict[str, CommittedAlert] = {}  # what has been confirmed sent to slack
    staging: dict[str, StagedTransition] = {}  # upcoming flushes
    last_daily_report: str | None = None  # "YYYY-MM-DD" (UTC) digest dedup
    last_fault_report: datetime | None = None  # end of the last advisory window
    reported_failures: dict[str, str] = {}  # check_function -> error message
