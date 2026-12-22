"""Faults that heal by replacement, for the periodic advisory.

Crashed replicas and pilot jobs that end early are replaced within a poll or
two, so they are not alerts. The soft-deleted rows they leave behind are
summarized every few hours instead.
"""

from collections import defaultdict
from datetime import datetime, timedelta

import sqlalchemy as sa

from first_common.schema.types import ReplicaState
from first_gateway.controllers.workers.health_alerter.types import Fault
from first_gateway.controllers.workers.pilot_job_controller import IDLE_REASON
from first_gateway.database.models import (
    Cluster,
    PilotDeployment,
    PilotJob,
    PilotReplica,
)
from first_gateway.settings import ClientState

# A job ending this close to its walltime ended normally.
_WALLTIME_MARGIN = timedelta(minutes=10)
_FAULT_STATES = [ReplicaState.error.value, ReplicaState.start_timeout.value]


def _first_line(message: str, name: str, limit: int = 200) -> str:
    """A state message's headline: the log tail follows it on later lines."""
    line = message.strip().partition("\n")[0].replace(f" {name}", "")
    return line.rstrip(":")[:limit]


def _plural(n: int, noun: str) -> str:
    return f"{n} {noun}" if n == 1 else f"{n} {noun}s"


def _duration(delta: timedelta) -> str:
    minutes = int(delta.total_seconds() // 60)
    return f"{minutes // 60}h" if minutes >= 60 else f"{minutes}m"


async def recent_faults(
    client_state: ClientState, since: datetime, until: datetime
) -> list[Fault]:
    """
    Replica failures and early pilot job exits in (since, until], one line per
    deployment and state, or per cluster. Clusters under maintenance are
    skipped: losing replicas and jobs is expected there.
    """
    async with client_state.db_sessionmaker() as sess:
        replicas = (
            await sess.execute(
                sa.select(
                    PilotReplica.name,
                    PilotReplica.pilot_deployment_name,
                    PilotReplica.state,
                    PilotReplica.state_message,
                    PilotDeployment.cluster_name,
                )
                .join(
                    PilotDeployment,
                    PilotReplica.pilot_deployment_name == PilotDeployment.name,
                )
                .where(
                    PilotReplica.state.in_(_FAULT_STATES),
                    PilotReplica.stopped_at > since,
                    PilotReplica.stopped_at <= until,
                )
                .order_by(PilotReplica.stopped_at)
            )
        ).all()
        # scheduled_deletion_at is when the controller saw the job end;
        # deleted_at can lag it.
        jobs = (
            await sess.execute(
                sa.select(
                    PilotJob.name,
                    PilotJob.cluster_name,
                    PilotJob.time_started,
                    PilotJob.scheduled_deletion_at,
                    PilotJob.walltime_min,
                    PilotJob.deletion_reason,
                )
                .where(
                    PilotJob.time_started.is_not(None),
                    PilotJob.scheduled_deletion_at > since,
                    PilotJob.scheduled_deletion_at <= until,
                )
                .order_by(PilotJob.scheduled_deletion_at)
            )
        ).all()
        maintenance = await Cluster.maintenance_notices(sess)

    faults: list[Fault] = []

    by_state = defaultdict(list)
    for r in replicas:
        if r.cluster_name not in maintenance:
            by_state[r.pilot_deployment_name, r.state].append(r)
    for (deployment, state), rows in sorted(by_state.items()):
        last = rows[-1]
        summary = f"{deployment}: {_plural(len(rows), 'replica')} {state}"
        if reason := _first_line(last.state_message, last.name):
            summary = f"{summary} (last: {reason})"
        faults.append(Fault(summary, detail=last.state_message))

    early = defaultdict(list)
    for j in jobs:
        remaining = (
            j.time_started + timedelta(minutes=j.walltime_min) - j.scheduled_deletion_at
        )
        reason = j.deletion_reason or ""
        if (
            j.cluster_name in maintenance
            or remaining <= _WALLTIME_MARGIN
            or reason.startswith(IDLE_REASON)
        ):
            continue
        early[j.cluster_name].append(
            (_duration(remaining), f"{j.name}: {_duration(remaining)} left. {reason}")
        )
    for cluster, exits in sorted(early.items()):
        faults.append(
            Fault(
                f"Cluster {cluster}: {_plural(len(exits), 'pilot job')} ended early "
                f"(last: {exits[-1][0]} before walltime)",
                detail="\n".join(line for _, line in exits),
            )
        )
    return faults
