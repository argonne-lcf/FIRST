from dataclasses import dataclass

from first_common.schema.resources.runtime import (
    AlertGroup,
    Severity,
    StagedTransition,
)


@dataclass(frozen=True)
class Observation:
    """
    A single health check observation.

    - `key` is stable internal identity
    - The system alerts whenever `status` changes from what was last sent to
      Slack, so `status` must be stable across benign churn (e.g. a rising
      retry count belongs in `summary`, not `status`).
    - `summary` is the human-readable degradation line shown in Slack.
    - `display_name` is the human-readable resource name alone, used to render the
      recovery line
    - `detail` is the full, untruncated context (e.g. a multi-line scheduler
      error) posted in a Slack thread under the alert. Empty means no thread.
    """

    key: str
    status: str
    summary: str
    severity: Severity
    display_name: str = ""
    recovery_hint: str = ""
    detail: str = ""
    debounce_s: float | None = None
    owner: str = ""
    group: AlertGroup = "Other"


@dataclass
class CheckResult:
    """
    The result of a check function, which returns many observations or fails.

    - `error_msg` is the terse one-line failure shown in the channel.
    - `detail` is the full traceback, posted in a thread under the alert.
    """

    check_function: str
    success: bool
    error_msg: str | None
    observations: list[Observation]
    detail: str = ""


@dataclass
class FlushPlan:
    """
    Matured transitions (stable status) that are ready to post to Slack.
    """

    degradations: list[StagedTransition]  # status != ""
    recoveries: list[StagedTransition]  # status == ""


@dataclass(frozen=True)
class Fault:
    """One line of the periodic fault advisory; `detail` goes in its thread."""

    summary: str
    detail: str = ""


@dataclass
class DigestRow:
    """One named resource line in the daily digest.

    `counts` maps child state -> count (pilot jobs for a cluster, replicas for
    a pilot deployment); None when the resource has no children (static).
    """

    name: str
    status: str
    counts: dict[str, int] | None = None
