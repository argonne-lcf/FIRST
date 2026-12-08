from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit

import sqlalchemy as sa
from fastapi import APIRouter
from pydantic import BaseModel

from first_common.schema.base_scheduler import SchedulerJobState
from first_common.schema.pilot import NODE_MONITOR_FRESH_SEC
from first_common.schema.types import HealthCheckResult

from ...apiserver.dependencies import AppState, DbSession, RedisRepo
from ...database.models import PilotJob
from ...database.redis.router_config import RouterConfig

router = APIRouter(prefix="/discovery/v1")


class PrometheusTarget(BaseModel):
    """A single target group in a Prometheus HTTP SD response."""

    targets: list[str]
    labels: dict[str, str]


@router.get("/prometheus", response_model=list[PrometheusTarget])
async def prometheus_service_discovery(
    state: AppState,
    mtls_cert_file: str | None = None,
    pilot_cluster: str | None = None,
) -> list[PrometheusTarget]:
    """Prometheus HTTP Service Discovery endpoint for live model backends.

    Advertises every live backend whose deployment exposes a
    `prometheus_metrics_path` as a scrape target.  The metrics URL is split
    into the `__address__`/`__scheme__`/`__metrics_path__` magic labels so a
    single host:port can host many distinct metrics paths; `__scrape_interval__`
    carries the deployment's scrape interval.  `instance` is pinned to the
    unique, non-recycling backend id rather than the (shared) address.

    Prometheus sets one `tls_config` per scrape job, so each mTLS certificate
    set and each pilot cluster (whose pilots carry their own TLS server name)
    needs its own job. `pilot_cluster` selects only the pilot backends on that
    cluster; `mtls_cert_file` selects the static backends presenting that
    client cert. With neither, only static backends without mTLS are listed.

    Returns HTTP 200 with an empty list when there are no targets.  The whole
    target list is returned on every scrape; Prometheus keeps its cached list
    if a refresh fails.
    """
    seen: set[str] = set()
    targets: list[PrometheusTarget] = []

    config = await RouterConfig.load(state.redis)

    for model in config.models:
        for dep in model.deployments:
            if not dep.backends or not dep.prometheus_metrics_path:
                continue
            path = dep.prometheus_metrics_path.lstrip("/")
            if dep.kind == "pilot":
                if dep.cluster_name != pilot_cluster:
                    continue
            elif pilot_cluster is not None:
                continue
            for backend in dep.backends:
                cert_file = backend.mtls.cert_file if backend.mtls else None
                if cert_file != mtls_cert_file:
                    continue
                metrics_url = f"{backend.model_url}/{path}"
                if metrics_url in seen:
                    continue
                seen.add(metrics_url)
                parts = urlsplit(metrics_url)
                targets.append(
                    PrometheusTarget(
                        targets=[parts.netloc],
                        labels={
                            "__scheme__": parts.scheme,
                            "__metrics_path__": parts.path,
                            "__scrape_interval__": f"{dep.prometheus_scrape_interval_sec}s",
                            "model": model.name,
                            "deployment": dep.name,
                            "instance": backend.id,
                        },
                    )
                )

    return targets


@router.get(
    "/prometheus/pilot-nodes",
    response_model=list[PrometheusTarget],
    include_in_schema=False,
)
async def prometheus_pilot_node_discovery(
    sess: DbSession,
    repo: RedisRepo,
    pilot_cluster: str,
) -> list[PrometheusTarget]:
    """List fresh node monitors on live pilots, irrespective of replica state."""
    jobs = list(
        await sess.scalars(
            sa.select(PilotJob)
            .where(
                PilotJob.cluster_name == pilot_cluster,
                PilotJob.scheduler_state == SchedulerJobState.running.value,
                PilotJob.manager_health == HealthCheckResult.healthy.value,
                PilotJob.manager_url.is_not(None),
                PilotJob.scheduled_deletion_at.is_(None),
                PilotJob.deleted_at.is_(None),
            )
            .order_by(PilotJob.uid)
        )
    )
    snapshots = await repo.get_pilot_node_targets([job.uid for job in jobs])
    now = datetime.now(timezone.utc)
    oldest = now - timedelta(seconds=NODE_MONITOR_FRESH_SEC)
    latest = now + timedelta(seconds=5)  # Do not accept an indefinitely future sample.
    by_host: dict[str, PrometheusTarget | None] = {}
    for job, snapshot in zip(jobs, snapshots, strict=True):
        if snapshot is None or not job.manager_url:
            continue
        url = urlsplit(job.manager_url)
        if url.scheme != "https" or not url.hostname or url.username is not None:
            continue
        for node in sorted(snapshot.nodes, key=lambda candidate: candidate.rank):
            stamp = node.observed_at
            if (
                stamp is None
                or stamp.utcoffset() is None
                or not oldest < stamp <= latest
            ):
                continue
            host = node.hostname
            if host in by_host:
                # A physical host cannot be attributed to either pilot when
                # their fresh claims conflict. Suppress all such targets.
                by_host[host] = None
                continue
            by_host[host] = PrometheusTarget(
                targets=[url.netloc],
                labels={
                    "__scheme__": "https",
                    "__metrics_path__": f"/node-metrics/{snapshot.incarnation}/{node.rank}/metrics",
                    "exporter_type": "node",
                    "cluster": pilot_cluster,
                    "pilot_job": job.name,
                    "node": host,
                    "instance": f"{pilot_cluster}/{job.uid}/{snapshot.incarnation}/{host}",
                },
            )
    return [target for target in by_host.values() if target is not None]
