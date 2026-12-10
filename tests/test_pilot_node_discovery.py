from datetime import datetime, timezone
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock, Mock

from first_common.schema.pilot import HostGpus, PilotJobStatus, PilotResources
from first_common.schema.resources.runtime import PilotJobRuntime
from first_gateway.controllers.routes.discovery import prometheus_pilot_node_discovery
from first_gateway.controllers.workers.pilot_replica_observer import (
    PilotReplicaObserver,
)
from first_gateway.database.models import PilotJob
from first_gateway.database.redis.repo import RedisRepo
from first_gateway.settings import ClientState


def _runtime(*hostnames: str, incarnation: str | None = "a" * 32) -> PilotJobRuntime:
    return PilotJobRuntime(
        resources=PilotResources(
            hosts=[HostGpus(hostname=hostname, gpus=[]) for hostname in hostnames]
        ),
        node_monitor_incarnation=incarnation,
    )


async def test_pilot_node_discovery_uses_healthy_allocations_and_rank_order() -> None:
    # The jobs have no replica state (an idle pilot is still scrapeable).
    sess = AsyncMock()
    sess.scalars.return_value = [
        PilotJob(uid=1, name="tara-a", manager_url="https://10.1.0.1:9443/control/"),
        PilotJob(uid=2, name="tara-b", manager_url="https://10.1.0.2:9443/control/"),
        PilotJob(uid=3, name="tara-c", manager_url="https://10.1.0.3:9443/control/"),
    ]
    repo = AsyncMock(spec=RedisRepo)
    # The monitored pilot is scrapeable even without a sample observation.
    # Old/unconfigured pilots and expired runtime records have no target.
    epoch = "a" * 32
    repo.get_pilot_job_runtimes.return_value = [
        _runtime("Node1.example.", "node0.example", incarnation=epoch),
        _runtime("other.example", incarnation=None),
        None,
    ]

    result = await prometheus_pilot_node_discovery(sess, repo, "tara")

    repo.get_pilot_job_runtimes.assert_awaited_once_with([1, 2, 3])
    stmt = str(
        sess.scalars.call_args.args[0].compile(compile_kwargs={"literal_binds": True})
    )
    for guard in (
        "pilot_job.cluster_name = 'tara'",
        "pilot_job.scheduler_state = 'running'",
        "pilot_job.manager_health = 'healthy'",
        "pilot_job.manager_url IS NOT NULL",
        "pilot_job.scheduled_deletion_at IS NULL",
        "pilot_job.deleted_at IS NULL",
    ):
        assert guard in stmt
    assert [target.targets for target in result] == [["10.1.0.1:9443"]] * 2
    assert [target.labels["node"] for target in result] == ["node1", "node0"]
    assert [target.labels["__metrics_path__"] for target in result] == [
        f"/node-metrics/{epoch}/0/metrics",
        f"/node-metrics/{epoch}/1/metrics",
    ]
    assert len({target.labels["instance"] for target in result}) == 2
    assert all(target.labels["__scheme__"] == "https" for target in result)


async def test_empty_pilot_node_discovery_does_not_read_redis() -> None:
    sess = AsyncMock()
    sess.scalars.return_value = []
    repo = AsyncMock(spec=RedisRepo)
    assert await prometheus_pilot_node_discovery(sess, repo, "tara") == []
    repo.get_pilot_job_runtimes.assert_not_awaited()


async def test_new_incarnation_does_not_reuse_scrape_path_or_instance() -> None:
    sess = AsyncMock()
    sess.scalars.return_value = [
        PilotJob(uid=1, name="tara-a", manager_url="https://10.1.0.1:9443/control/"),
    ]
    repo = AsyncMock(spec=RedisRepo)
    repo.get_pilot_job_runtimes.side_effect = [
        [_runtime("node0", incarnation=hex_char * 32)] for hex_char in ("a", "b")
    ]
    [old] = await prometheus_pilot_node_discovery(sess, repo, "tara")
    [new] = await prometheus_pilot_node_discovery(sess, repo, "tara")
    assert old.targets == new.targets
    assert old.labels["__metrics_path__"] != new.labels["__metrics_path__"]
    assert old.labels["instance"] != new.labels["instance"]


async def test_discovery_suppresses_conflicting_physical_hosts() -> None:
    sess = AsyncMock()
    sess.scalars.return_value = [
        PilotJob(uid=1, name="tara-a", manager_url="https://10.1.0.1:9443/control/"),
        PilotJob(uid=2, name="tara-b", manager_url="https://10.1.0.2:9443/control/"),
    ]
    repo = AsyncMock(spec=RedisRepo)
    repo.get_pilot_job_runtimes.return_value = [
        _runtime("Shared.site", "good-a"),
        _runtime("shared", "good-b", incarnation="b" * 32),
    ]
    result = await prometheus_pilot_node_discovery(sess, repo, "tara")
    assert [target.labels["node"] for target in result] == ["good-a", "good-b"]
    assert all(
        target.labels["__metrics_path__"].endswith("/1/metrics") for target in result
    )


async def test_status_observer_records_route_identity_in_ordinary_runtime() -> None:
    repo = AsyncMock(spec=RedisRepo)
    # The ordinary status update checks for draining replicas. Keep its
    # database read local to this monitoring unit test.
    session = AsyncMock()
    session.__aenter__.return_value = session
    session.scalars.return_value = []
    observer = object.__new__(PilotReplicaObserver)
    observer.client_state = cast(
        ClientState,
        SimpleNamespace(redis_repo=repo, db_sessionmaker=Mock(return_value=session)),
    )
    now = datetime.now(timezone.utc)
    job = PilotJob(
        uid=1,
        name="tara-a",
        manager_health="healthy",
        resources={"hosts": []},
        idle_since=now,
    )
    resources = PilotResources(
        hosts=[HostGpus(hostname=f"node{rank}.example", gpus=[]) for rank in range(3)]
    )

    # Unconfigured/older pilots keep the runtime's current serialized shape.
    await observer.update_job_status(
        job, PilotJobStatus(resources=resources, replicas=[])
    )
    expected = PilotJobRuntime(resources=resources)
    repo.set_pilot_job_runtime.assert_awaited_once_with(1, expected)
    assert "node_monitor_incarnation" not in expected.model_dump(mode="json")

    # The same inventory write carries the monitor's route incarnation.
    epoch = "a" * 32
    await observer.update_job_status(
        job,
        PilotJobStatus(
            resources=resources,
            replicas=[],
            node_monitor_incarnation=epoch,
        ),
    )
    repo.set_pilot_job_runtime.assert_awaited_with(
        1, PilotJobRuntime(resources=resources, node_monitor_incarnation=epoch)
    )
    assert repo.set_pilot_job_runtime.await_count == 2
