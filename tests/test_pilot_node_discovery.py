from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock, Mock

from first_common.schema.pilot import (
    HostGpus,
    NodeMonitorStatus,
    PilotJobStatus,
    PilotResources,
)
from first_gateway.controllers.routes.discovery import prometheus_pilot_node_discovery
from first_gateway.controllers.workers.pilot_replica_observer import (
    PilotReplicaObserver,
)
from first_gateway.database.models import PilotJob
from first_gateway.database.redis.repo import PilotNodeTargets, RedisRepo
from first_gateway.settings import ClientState


def _node(rank: int, host: str, age: float = 0) -> NodeMonitorStatus:
    return NodeMonitorStatus(
        rank=rank,
        hostname=host,
        observed_at=datetime.now(timezone.utc) - timedelta(seconds=age),
    )


async def test_pilot_node_discovery_uses_healthy_jobs_and_fresh_rank_receipts() -> None:
    # The jobs have no replica state (an idle pilot is still scrapeable).
    sess = AsyncMock()
    sess.scalars.return_value = [
        PilotJob(uid=1, name="tara-a", manager_url="https://10.1.0.1:9443/control/"),
        PilotJob(uid=2, name="tara-b", manager_url="https://10.1.0.2:9443/control/"),
        PilotJob(uid=3, name="tara-c", manager_url="https://10.1.0.3:9443/control/"),
    ]
    repo = AsyncMock(spec=RedisRepo)
    # One two-node pilot has fresh samples, a second (unconfigured, or expired)
    # has no receipt, and the third last reported no fresh ranks.
    epoch = "a" * 32
    repo.get_pilot_node_targets.return_value = [
        PilotNodeTargets(
            incarnation=epoch, nodes=[_node(1, "node1"), _node(0, "node0")]
        ),
        None,
        PilotNodeTargets(incarnation="b" * 32, nodes=[]),
    ]

    result = await prometheus_pilot_node_discovery(sess, repo, "tara")

    repo.get_pilot_node_targets.assert_awaited_once_with([1, 2, 3])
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
    assert [target.labels["node"] for target in result] == ["node0", "node1"]
    assert [target.labels["__metrics_path__"] for target in result] == [
        f"/node-metrics/{epoch}/0/metrics",
        f"/node-metrics/{epoch}/1/metrics",
    ]
    assert len({target.labels["instance"] for target in result}) == 2
    assert all(target.labels["__scheme__"] == "https" for target in result)


async def test_new_incarnation_does_not_reuse_scrape_path_or_instance() -> None:
    sess = AsyncMock()
    sess.scalars.return_value = [
        PilotJob(uid=1, name="tara-a", manager_url="https://10.1.0.1:9443/control/"),
    ]
    repo = AsyncMock(spec=RedisRepo)
    repo.get_pilot_node_targets.side_effect = [
        [PilotNodeTargets(incarnation=hex_char * 32, nodes=[_node(0, "node0")])]
        for hex_char in ("a", "b")
    ]
    [old] = await prometheus_pilot_node_discovery(sess, repo, "tara")
    [new] = await prometheus_pilot_node_discovery(sess, repo, "tara")
    assert old.targets == new.targets
    assert old.labels["__metrics_path__"] != new.labels["__metrics_path__"]
    assert old.labels["instance"] != new.labels["instance"]


async def test_discovery_suppresses_conflicting_hosts_and_expired_rank_samples() -> (
    None
):
    sess = AsyncMock()
    sess.scalars.return_value = [
        PilotJob(uid=1, name="tara-a", manager_url="https://10.1.0.1:9443/control/"),
        PilotJob(uid=2, name="tara-b", manager_url="https://10.1.0.2:9443/control/"),
    ]
    repo = AsyncMock(spec=RedisRepo)
    repo.get_pilot_node_targets.return_value = [
        PilotNodeTargets(
            incarnation="a" * 32,
            nodes=[_node(0, "shared"), _node(1, "expired", age=46), _node(2, "good-a")],
        ),
        PilotNodeTargets(
            incarnation="b" * 32,
            nodes=[_node(0, "shared"), _node(1, "good-b"), _node(2, "future", age=-60)],
        ),
    ]
    result = await prometheus_pilot_node_discovery(sess, repo, "tara")
    assert [target.labels["node"] for target in result] == ["good-a", "good-b"]


async def test_status_observer_writes_only_current_allocation_ranks() -> None:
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

    # Unconfigured/older pilots have no extra Redis reads or writes.
    await observer.update_job_status(
        job, PilotJobStatus(resources=resources, replicas=[])
    )
    repo.set_pilot_node_targets.assert_not_awaited()

    # A misbound rank and a stale rank must not replace a good node.
    epoch = "a" * 32
    await observer.update_job_status(
        job,
        PilotJobStatus(
            resources=resources,
            replicas=[],
            node_monitor_incarnation=epoch,
            node_monitors=[
                NodeMonitorStatus(rank=1, hostname="node1", observed_at=now),
                NodeMonitorStatus(rank=1, hostname="node1.example", observed_at=now),
                NodeMonitorStatus(rank=0, hostname="node1", observed_at=now),
                NodeMonitorStatus(rank=2, hostname="node2"),
            ],
        ),
    )
    repo.set_pilot_node_targets.assert_awaited_once_with(
        1,
        PilotNodeTargets(
            incarnation=epoch,
            nodes=[NodeMonitorStatus(rank=1, hostname="node1", observed_at=now)],
        ),
    )

    # A pilot is still healthy even when all its monitoring data disappears.
    await observer.update_job_status(
        job,
        PilotJobStatus(
            resources=resources,
            replicas=[],
            node_monitor_incarnation=epoch,
            node_monitors=[],
        ),
    )
    repo.set_pilot_node_targets.assert_awaited_with(
        1, PilotNodeTargets(incarnation=epoch, nodes=[])
    )


async def test_redis_node_receipt_expires_independently_of_job_state() -> None:
    client = AsyncMock()
    repo = RedisRepo(client)
    targets = PilotNodeTargets(incarnation="a" * 32, nodes=[_node(1, "node1")])
    await repo.set_pilot_node_targets(1, targets)
    client.set.assert_awaited_once_with(
        "pilot_job:1:node_targets", targets.model_dump_json(), ex=30
    )

    client.mget.return_value = [targets.model_dump_json(), None]
    assert await repo.get_pilot_node_targets([1, 2]) == [targets, None]
