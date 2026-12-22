"""Tests for the HealthAlerter worker.

The debounce/recovery logic lives in the pure `advance()` function and is
tested there with plain dicts and an injected clock — no DB or Redis. The
integration tests only cover poll() wiring (checks → advance → post → commit →
Redis) and the real SQL in each check function.
"""

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
import sqlalchemy as sa
from pydantic import SecretStr
from redis.asyncio import Redis
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from first_common.schema.base_scheduler import JobStatusInfo, SchedulerJobState
from first_common.schema.pilot import PilotClientRole
from first_common.schema.resources.runtime import (
    CommittedAlert,
    HealthAlertState,
    Severity,
    StagedTransition,
)
from first_common.schema.types import (
    HealthCheckResult,
    PilotDeploymentState,
    ReplicaState,
)
from first_gateway import Settings
from first_gateway.controllers.workers.health_alerter.checks import (
    CHECK_REGISTRY,
    Check,
    _health_reason,
    check_cluster_health,
    check_db_liveness,
    check_pilot_client_cert,
    check_pilot_deployment,
    check_pilot_job,
    check_pilot_replica,
    check_pilot_starts,
    check_quarantined_nodes,
    check_static_deployment,
)
from first_gateway.controllers.workers.health_alerter.faults import recent_faults
from first_gateway.controllers.workers.health_alerter.slack import (
    build_alert_blocks,
)
from first_gateway.controllers.workers.health_alerter.types import (
    Observation,
)
from first_gateway.controllers.workers.health_alerter.worker import (
    HealthAlerter,
    advance,
)
from first_gateway.database.models import (
    AccessGroup,
    Cluster,
    Model,
    PilotDeployment,
    PilotJob,
    PilotReplica,
    StaticDeployment,
)
from first_gateway.database.redis.repo import RedisRepo
from first_gateway.services.certmanager import gen_ca_pem, generate_client_cert

from .fixtures.db import LAUNCH_TEMPLATE_NAME, launch_template
from .fixtures.pki import PilotPKI

DEBOUNCE = timedelta(seconds=45)

# A plausible chat.postMessage `ts`; truthy so threading wiring is exercised.
FAKE_TS = "1700000000.000100"


def _obs(
    key: str, status: str, severity: Severity = "crit", owner: str = "check_x"
) -> Observation:
    return Observation(
        key=key, status=status, summary=status, severity=severity, owner=owner
    )


# ---------------------------------------------------------------------------
# Pure state-machine tests (no DB / Redis / clock)
# ---------------------------------------------------------------------------


def test_advance_stages_then_matures() -> None:
    t0 = datetime(2025, 1, 1, tzinfo=timezone.utc)
    state = HealthAlertState()
    obs = [_obs("cluster/1/health", "unhealthy")]

    plan = advance(state, obs, {"check_x"}, t0, DEBOUNCE)
    assert plan.degradations == []  # staged, not matured
    assert "cluster/1/health" in state.staging

    plan = advance(state, obs, {"check_x"}, t0 + timedelta(seconds=46), DEBOUNCE)
    assert [s.key for s in plan.degradations] == ["cluster/1/health"]


def test_advance_swallows_flap() -> None:
    """Degrade then clear inside the debounce window → nothing matures."""
    t0 = datetime(2025, 1, 1, tzinfo=timezone.utc)
    state = HealthAlertState()
    key = "cluster/1/health"

    advance(state, [_obs(key, "unhealthy")], {"check_x"}, t0, DEBOUNCE)
    plan = advance(state, [], {"check_x"}, t0 + timedelta(seconds=30), DEBOUNCE)

    assert plan.degradations == []
    assert plan.recoveries == []
    assert key not in state.staging  # stale entry cleared


def test_advance_recovery_scoped_to_ran_checks() -> None:
    """A committed key whose owning check did NOT run is not recovered."""
    t0 = datetime(2025, 1, 1, tzinfo=timezone.utc)
    state = HealthAlertState(
        committed={
            "postgres": CommittedAlert(
                key="postgres", status="down", owner="check_db_liveness"
            )
        }
    )
    # check_db_liveness raised this tick → absent from ran_checks
    advance(state, [], {"check_host"}, t0, DEBOUNCE)
    assert "postgres" not in state.staging


def test_advance_recovery_matures_and_commits() -> None:
    t0 = datetime(2025, 1, 1, tzinfo=timezone.utc)
    key = "cluster/1/health"
    state = HealthAlertState(
        committed={key: CommittedAlert(key=key, status="unhealthy", owner="check_x")}
    )

    advance(state, [], {"check_x"}, t0, DEBOUNCE)
    plan = advance(state, [], {"check_x"}, t0 + timedelta(seconds=46), DEBOUNCE)

    assert [s.key for s in plan.recoveries] == [key]
    HealthAlerter._commit(state, plan)
    assert key not in state.committed
    assert key not in state.staging


def test_advance_info_recovery_clears_committed() -> None:
    """Regression: an info-level recovery must clear committed, not leak it."""
    t0 = datetime(2025, 1, 1, tzinfo=timezone.utc)
    key = "pilotjob/1/idle"
    state = HealthAlertState(
        committed={
            key: CommittedAlert(
                key=key, status="idle", severity="info", owner="check_pilot_job"
            )
        }
    )

    advance(state, [], {"check_pilot_job"}, t0, DEBOUNCE)
    plan = advance(state, [], {"check_pilot_job"}, t0 + timedelta(seconds=46), DEBOUNCE)

    # reported so the caller can clear committed
    assert [s.key for s in plan.recoveries] == [key]
    HealthAlerter._commit(state, plan)
    assert key not in state.committed  # cleared despite info severity


def test_advance_stable_status_no_realert_on_rising_count() -> None:
    """A rising reconcile count (same status) must not re-mature after commit."""
    t0 = datetime(2025, 1, 1, tzinfo=timezone.utc)
    key = "pilotjob/1/reconcile"
    state = HealthAlertState(
        committed={
            key: CommittedAlert(
                key=key,
                status="reconcile_failing",
                display_name="PilotJob p1",
                recovery_hint="4 reconcile failures",
                owner="check_pilot_job",
            )
        }
    )

    def _rec(n: int) -> Observation:
        return Observation(
            key=key,
            status="reconcile_failing",
            summary=f"PilotJob p1: {n} reconcile failures",
            display_name="PilotJob p1",
            recovery_hint=f"{n} reconcile failures",
            severity="crit",
            owner="check_pilot_job",
        )

    # Count climbs 5 -> 6; status is unchanged so nothing re-alerts...
    plan = advance(state, [_rec(5)], {"check_pilot_job"}, t0, DEBOUNCE)
    assert plan.degradations == []
    plan = advance(
        state, [_rec(6)], {"check_pilot_job"}, t0 + timedelta(seconds=60), DEBOUNCE
    )
    assert plan.degradations == []
    assert key not in state.staging
    # ...but the committed recovery context tracks the latest count.
    assert state.committed[key].recovery_hint == "6 reconcile failures"


def test_detail_committed_and_refreshed() -> None:
    """An Observation's detail is committed and tracks the latest tick, so the
    admin console can show it under the alert."""
    t0 = datetime(2025, 1, 1, tzinfo=timezone.utc)
    key = "cluster/1/quarantine/7.pbs"
    state = HealthAlertState()

    def _obs(detail: str) -> Observation:
        return Observation(
            key=key,
            status="running",
            summary="quarantine job 7.pbs is running",
            severity="warn",
            detail=detail,
            owner="check_quarantined_nodes",
        )

    ran = {"check_quarantined_nodes"}
    advance(state, [_obs("Evidence: a")], ran, t0, DEBOUNCE)
    plan = advance(state, [_obs("Evidence: b")], ran, t0 + 2 * DEBOUNCE, DEBOUNCE)
    HealthAlerter._commit(state, plan)
    assert state.committed[key].detail == "Evidence: b"

    advance(state, [_obs("Evidence: c")], ran, t0 + 3 * DEBOUNCE, DEBOUNCE)
    assert state.committed[key].detail == "Evidence: c"


def test_advance_per_key_debounce_override() -> None:
    """A transition with its own debounce_s uses it instead of the default."""
    t0 = datetime(2025, 1, 1, tzinfo=timezone.utc)
    state = HealthAlertState()
    obs = [
        Observation(
            key="cluster/1/health",
            status="unhealthy",
            summary="Cluster c: unhealthy",
            severity="crit",
            owner="check_x",
            debounce_s=300.0,
        )
    ]

    advance(state, obs, {"check_x"}, t0, DEBOUNCE)
    # Past the 45s default but inside the 300s override → not matured yet.
    plan = advance(state, obs, {"check_x"}, t0 + timedelta(seconds=60), DEBOUNCE)
    assert plan.degradations == []
    # Past the override window → matured.
    plan = advance(state, obs, {"check_x"}, t0 + timedelta(seconds=301), DEBOUNCE)
    assert [s.key for s in plan.degradations] == ["cluster/1/health"]


# ---------------------------------------------------------------------------
# Slack block tests
# ---------------------------------------------------------------------------


def test_alert_blocks_degradation_header() -> None:
    now = datetime.now(timezone.utc)
    staged = StagedTransition(
        key="cluster/1/health",
        status="unhealthy",
        severity="crit",
        summary="bad",
        group="Clusters",
        first_seen=now,
    )
    blocks = build_alert_blocks([staged], [], [])
    assert blocks[0]["text"]["text"] == "🚨 Health degradation"


def test_alert_blocks_recovery_header() -> None:
    now = datetime.now(timezone.utc)
    staged = StagedTransition(
        key="cluster/1/health", status="", group="Clusters", first_seen=now
    )
    blocks = build_alert_blocks([], [staged], [])
    assert blocks[0]["text"]["text"] == "✅ Recovery"


def test_alert_blocks_failed_checks() -> None:
    blocks = build_alert_blocks([], [], [("check_db_liveness", "connection refused")])
    assert "check_db_liveness" in blocks[1]["text"]["text"]


def test_alert_blocks_omit_internal_key() -> None:
    """Degradation lines show the human summary, never the internal PK/key."""
    now = datetime.now(timezone.utc)
    staged = StagedTransition(
        key="pilotreplica/8/reconcile",
        status="reconcile_failing",
        severity="crit",
        summary="PilotReplica tara/openai/gpt-oss-20b/replica/753c6653: 4 reconcile failures",
        display_name="PilotReplica tara/openai/gpt-oss-20b/replica/753c6653",
        group="Pilot Replicas",
        first_seen=now,
    )
    text = build_alert_blocks([staged], [], [])[1]["text"]["text"]
    assert "pilotreplica/8/reconcile" not in text
    assert "753c6653: 4 reconcile failures" in text


def test_alert_blocks_contextual_recovery() -> None:
    """Recovery maps to '{resource} recovered after {hint}', no bare key."""
    now = datetime.now(timezone.utc)
    staged = StagedTransition(
        key="pilotreplica/8/reconcile",
        status="",
        severity="crit",
        display_name="PilotReplica tara/openai/gpt-oss-20b/replica/cc23c780",
        recovery_hint="5 reconcile failures",
        group="Pilot Replicas",
        first_seen=now,
    )
    text = build_alert_blocks([], [staged], [])[1]["text"]["text"]
    assert (
        "PilotReplica tara/openai/gpt-oss-20b/replica/cc23c780 "
        "recovered after 5 reconcile failures" in text
    )
    assert "pilotreplica/8/reconcile" not in text


def test_error_tail_keeps_meaningful_end() -> None:
    """A traceback keeps the final exception line, not the boilerplate head."""
    from first_gateway.controllers.workers.health_alerter.checks import _error_tail

    tb = (
        "Traceback (most recent call last):\n"
        '  File "/x/subprocess.py", line 573, in run\n'
        "    raise CalledProcessError(retcode, process.args)\n"
        "subprocess.CalledProcessError: Command '['qsub']' returned non-zero exit status 1"
    )
    tail = _error_tail(tb)
    assert tail.startswith("subprocess.CalledProcessError")
    assert "Traceback" not in tail
    assert _error_tail(None) == ""
    assert _error_tail("   ") == ""


def test_exc_summary_falls_back_to_type_name() -> None:
    """A message-less exception yields its class name, never an empty string."""
    from first_gateway.controllers.workers.health_alerter.checks import _exc_summary

    assert _exc_summary(TimeoutError()) == "TimeoutError"
    assert _exc_summary(RuntimeError("boom")) == "boom"


def test_probe_hint() -> None:
    """The probe hint appears only when a health-check URL is configured."""
    from first_gateway.controllers.workers.health_alerter.checks import _probe_hint

    assert _probe_hint({"url": "https://sophia/health"}) == (
        " (probing https://sophia/health)"
    )
    assert _probe_hint({"url": ""}) == ""
    assert _probe_hint(None) == ""


# ---------------------------------------------------------------------------
# Integration fixtures & helpers (DB + Redis required)
# ---------------------------------------------------------------------------


@pytest.fixture
async def redis():  # type: ignore[no-untyped-def]
    url = Settings().redis_url
    r = Redis.from_url(url, decode_responses=True)
    await r.flushdb()
    try:
        yield r
    finally:
        await r.aclose()


def _make_alerter(
    db: async_sessionmaker[AsyncSession],
    redis: Redis,
) -> HealthAlerter:
    cs = MagicMock()
    cs.db_sessionmaker = db
    cs.redis = redis
    cs.redis_repo = RedisRepo(redis)
    cs.settings = MagicMock()
    cs.settings.health_slack_bot_token = SecretStr("xoxb-test-token")
    cs.settings.health_slack_channel = "C0TEST"
    cs.settings.gateway_health_url = "http://127.0.0.1/health"
    return HealthAlerter("health-alerter", cs, MagicMock())


async def _seed_parents(sess: AsyncSession) -> None:
    sess.add(AccessGroup(name="ag", allowed_groups=[], allowed_domains=[]))
    sess.add(Cluster(name="cl", health_check={"url": "", "debounce": 2}))
    await sess.flush()
    sess.add(Model(name="mdl", access_group_name="ag", supported_endpoints=["chat"]))
    sess.add(launch_template())
    await sess.flush()


async def _redis_state(redis: Redis) -> HealthAlertState:
    return await RedisRepo(redis).get_health_alert_state()


def _sd(
    name: str = "sd1", health: str = HealthCheckResult.unhealthy.value
) -> StaticDeployment:
    return StaticDeployment(
        name=name,
        cluster_name="cl",
        model_name="mdl",
        api_url="http://x",
        upstream_model_name="m",
        router_params={},
        health_check={"url": "", "debounce": 2},
        health=health,
        prometheus_scrape_interval_sec=30,
    )


def _digest_posted(mock_post: AsyncMock) -> bool:
    """True if any posted message was the daily digest (by header)."""
    return any(
        call.args[0] and call.args[0][0]["text"]["text"].startswith("📊")
        for call in mock_post.call_args_list
    )


def _pd(name: str, **kwargs: Any) -> PilotDeployment:
    return PilotDeployment(
        name=name,
        cluster_name="cl",
        model_name="mdl",
        launch_template_name=LAUNCH_TEMPLATE_NAME,
        router_params={},
        scaling_strategy=None,
        min_replicas=0,
        max_replicas=2,
        launch_spec={},
        prometheus_scrape_interval_sec=30,
        **kwargs,
    )


async def _boom_check(client_state: object) -> list[Observation]:
    raise RuntimeError("kaboom in check")


# ---------------------------------------------------------------------------
# poll() wiring tests
# ---------------------------------------------------------------------------


async def test_degradation_flush_and_commit(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    """Hold unhealthy past the debounce → one POST, committed after 2xx, round-tripped through Redis.

    StaticDeployment health uses the longer flappy debounce, so maturation is
    checked at >300s rather than the 45s worker default.
    """
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(_sd())

    t0 = datetime(2025, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    # Scope to the static-deployment check so unrelated infra checks (gateway /
    # controller unreachable in the test env) don't add their own alert/thread.
    only_sd = [c for c in CHECK_REGISTRY if c.func is check_static_deployment]
    with (
        patch.object(alerter, "_post_message", new_callable=AsyncMock) as mock_post,
        patch(
            "first_gateway.controllers.workers.health_alerter.worker.CHECK_REGISTRY",
            only_sd,
        ),
    ):
        mock_post.return_value = FAKE_TS

        await alerter.poll(t0)
        mock_post.assert_not_called()

        await alerter.poll(t0 + timedelta(seconds=301))
        # One parent post; the static-deployment degradation carries no detail,
        # so no thread reply follows.
        mock_post.assert_called_once()

        state = await _redis_state(redis)
        assert any(k.startswith("staticdeployment/") for k in state.committed)
        assert len(state.staging) == 0


async def test_recovery_after_committed(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    """A committed degradation clears → recovery posted and committed emptied."""
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(
            Cluster(
                name="cl2",
                health_check={"url": "", "debounce": 2},
                health=HealthCheckResult.unhealthy.value,
            )
        )

    t0 = datetime(2025, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    with patch.object(alerter, "_post_message", new_callable=AsyncMock) as mock_post:
        mock_post.return_value = FAKE_TS
        # Cluster health uses the flappy debounce; degradation matures at >300s
        # and the recovery inherits the same window from the committed alert.
        await alerter.poll(t0)
        await alerter.poll(t0 + timedelta(seconds=301))
        assert any(
            k.startswith("cluster/") for k in (await _redis_state(redis)).committed
        )

        async with db.begin() as sess:
            await sess.execute(
                update(Cluster)
                .where(Cluster.name == "cl2")
                .values(health=HealthCheckResult.healthy.value)
            )

        t1 = t0 + timedelta(seconds=400)
        await alerter.poll(t1)
        await alerter.poll(t1 + timedelta(seconds=301))

        assert not any(
            k.startswith("cluster/") for k in (await _redis_state(redis)).committed
        )


async def test_slack_failure_preserves_state(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    """Non-2xx leaves committed/staging intact for retry (no double-send)."""
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(_sd())

    t0 = datetime(2025, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    with patch.object(alerter, "_post_message", new_callable=AsyncMock) as mock_post:
        mock_post.return_value = None

        await alerter.poll(t0)
        await alerter.poll(t0 + timedelta(seconds=46))

        state = await _redis_state(redis)
        assert len(state.committed) == 0
        assert len(state.staging) > 0


async def test_info_transition_is_digest_only(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    """info-level states (idle) commit for the digest but never post in real time."""
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(
            PilotJob(
                name="cl/pilot-job/idle1",
                cluster_name="cl",
                walltime_min=60,
                num_nodes=1,
                gpus_per_node=4,
                idle_since=datetime(2025, 1, 1, tzinfo=timezone.utc),
            )
        )

    t0 = datetime(2025, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    # Restrict to the pilot-job check so unrelated infra checks (gateway /
    # controller unreachable in the test env) don't post.
    only_job = [c for c in CHECK_REGISTRY if c.func is check_pilot_job]
    with (
        patch.object(alerter, "_post_message", new_callable=AsyncMock) as mock_post,
        patch(
            "first_gateway.controllers.workers.health_alerter.worker.CHECK_REGISTRY",
            only_job,
        ),
    ):
        mock_post.return_value = FAKE_TS

        await alerter.poll(t0)
        await alerter.poll(t0 + timedelta(seconds=111))

        # No real-time alert posted for the idle state...
        assert not mock_post.called
        # ...but it is committed so the daily digest reflects it.
        assert any(k.endswith("/idle") for k in (await _redis_state(redis)).committed)


async def test_daily_digest(db: async_sessionmaker[AsyncSession], redis: Redis) -> None:
    """Digest fires once at/after 13:00 UTC and dedups within the day."""
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)

    t_noon = datetime(2025, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    t_1pm = datetime(2025, 1, 1, 13, 0, 0, tzinfo=timezone.utc)

    with patch.object(alerter, "_post_message", new_callable=AsyncMock) as mock_post:
        mock_post.return_value = FAKE_TS

        await alerter.poll(t_noon)
        assert not _digest_posted(mock_post)

        await alerter.poll(t_1pm)
        assert _digest_posted(mock_post)
        assert (await _redis_state(redis)).last_daily_report == "2025-01-01"

        mock_post.reset_mock()
        await alerter.poll(t_1pm + timedelta(minutes=1))
        assert not _digest_posted(mock_post)


async def test_daily_digest_names_clusters_and_deployments(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    """Digest lists every cluster by name with live status counts, and every
    deployment grouped by state (healthy first, offline last)."""
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(Cluster(name="empty-cl", health_check={"url": "", "debounce": 2}))
        # Truthy pilot_system marks a pilot-enabled cluster; contents unused here.
        sess.add(
            Cluster(
                name="idle-pilot-cl",
                health_check={"url": "", "debounce": 2},
                pilot_system={"scheduler": "pbs"},
            )
        )
        sess.add(_sd("sd1", HealthCheckResult.healthy.value))
        sess.add(_sd("sd2", HealthCheckResult.unhealthy.value))
        for name, state in [
            ("pd1", PilotDeploymentState.healthy),
            ("pd2", PilotDeploymentState.offline),
        ]:
            sess.add(
                PilotDeployment(
                    name=name,
                    cluster_name="cl",
                    model_name="mdl",
                    launch_template_name=LAUNCH_TEMPLATE_NAME,
                    router_params={},
                    scaling_strategy=None,
                    min_replicas=0,
                    max_replicas=3,
                    launch_spec={},
                    state=state.value,
                    prometheus_scrape_interval_sec=30,
                )
            )
        for i, (job_state, deleted) in enumerate(
            [
                (SchedulerJobState.running, False),
                (SchedulerJobState.running, False),
                (SchedulerJobState.queued, False),
                (SchedulerJobState.running, True),  # soft-deleted: not counted
            ]
        ):
            sess.add(
                PilotJob(
                    name=f"cl/pilot-job/{i}",
                    cluster_name="cl",
                    walltime_min=60,
                    num_nodes=1,
                    gpus_per_node=4,
                    scheduler_state=job_state.value,
                    deleted_at=datetime.now(timezone.utc) if deleted else None,
                )
            )
        await sess.flush()
        for i, replica_state in enumerate(
            [ReplicaState.ready, ReplicaState.ready, ReplicaState.launching]
        ):
            sess.add(
                PilotReplica(
                    name=f"pd1/replica/{i}",
                    pilot_deployment_name="pd1",
                    state=replica_state.value,
                )
            )

    blocks = await alerter._build_daily_digest([], {})
    text = "\n".join(b["text"]["text"] for b in blocks)

    assert text.splitlines() == [
        "📊 Daily Health Digest",
        "*Clusters* (3 total, all healthy)",
        "• cl: unknown (Pilot Jobs: 1 queued, 2 running)",
        "• empty-cl: unknown",
        "• idle-pilot-cl: unknown (Pilot Jobs: none)",
        "*2 Healthy Deployments*",
        "• pd1 (Replicas: 1 launching, 2 ready)",
        "• sd1 (StaticDeployment)",
        "*1 Unhealthy Deployment*",
        "• sd2 (StaticDeployment)",
        "*1 Offline Deployment*",
        "• pd2",
    ]


# ---------------------------------------------------------------------------
# Fault advisory tests
# ---------------------------------------------------------------------------

T0 = datetime(2025, 1, 1, 1, 0, 0, tzinfo=timezone.utc)


def _failed_replica(
    name: str, stopped_at: datetime, state: ReplicaState = ReplicaState.error
) -> PilotReplica:
    """A failed replica the drainer has already cleaned up."""
    return PilotReplica(
        name=name,
        pilot_deployment_name="pd1",
        state=state.value,
        state_message=f"Model replica {name} exited unexpectedly with code 1:\nlog tail",
        stopped_at=stopped_at,
        deleted_at=stopped_at,
    )


def _ended_job(name: str, ran_min: int, reason: str) -> PilotJob:
    """A 10h job that ended an hour into the window after running `ran_min`."""
    ended = T0 + timedelta(hours=1)
    return PilotJob(
        name=name,
        cluster_name="cl",
        walltime_min=600,
        num_nodes=1,
        gpus_per_node=4,
        time_started=ended - timedelta(minutes=ran_min),
        scheduled_deletion_at=ended,
        deletion_reason=reason,
        deleted_at=ended,
    )


async def test_recent_faults(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    alerter = _make_alerter(db, redis)
    until = T0 + timedelta(hours=6)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(_pd("pd1"))
        await sess.flush()
        sess.add_all(
            [
                _failed_replica("r-before", T0),  # the previous window's
                _failed_replica("r1", T0 + timedelta(hours=1)),
                _failed_replica("r2", until),
                _failed_replica(
                    "r3", T0 + timedelta(hours=2), ReplicaState.start_timeout
                ),
                _failed_replica(
                    "r-normal", T0 + timedelta(hours=2), ReplicaState.terminated
                ),
                _ended_job("j-early", 290, "Scheduler job is exiting."),
                _ended_job("j-walltime", 595, "Scheduler job is exiting."),
                _ended_job("j-idle", 290, "Idle for 60 min with no live replicas."),
            ]
        )

    faults = await recent_faults(alerter.client_state, T0, until)
    assert [f.summary for f in faults] == [
        "pd1: 2 replicas error (last: Model replica exited unexpectedly with code 1)",
        "pd1: 1 replica start_timeout "
        "(last: Model replica exited unexpectedly with code 1)",
        "Cluster cl: 1 pilot job ended early (last: 5h before walltime)",
    ]
    assert "log tail" in faults[0].detail
    assert "j-early" in faults[2].detail

    async with db.begin() as sess:
        await sess.execute(sa.update(Cluster).values(maintenance_notice="PM today"))
    assert await recent_faults(alerter.client_state, T0, until) == []


async def test_fault_advisory_posts_once_per_interval(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    """Batched at the interval, retried after a failed post, silent when empty."""
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(_pd("pd1"))
        await sess.flush()
        sess.add_all(
            [
                _failed_replica("r-old", T0 - timedelta(hours=1)),
                _failed_replica("r1", T0 + timedelta(hours=1)),
            ]
        )

    with (
        patch.object(alerter, "_post_message", new_callable=AsyncMock) as mock_post,
        patch(
            "first_gateway.controllers.workers.health_alerter.worker.CHECK_REGISTRY",
            [],
        ),
    ):
        mock_post.return_value = FAKE_TS
        await alerter.poll(T0)  # opens the window; r-old is not reported
        await alerter.poll(T0 + timedelta(hours=5))
        mock_post.assert_not_called()

        mock_post.return_value = None
        await alerter.poll(T0 + timedelta(hours=6))
        assert (await _redis_state(redis)).last_fault_report == T0

        mock_post.reset_mock()
        mock_post.return_value = FAKE_TS
        t_posted = T0 + timedelta(hours=6, minutes=2)
        await alerter.poll(t_posted)
        parent, thread = mock_post.call_args_list
        assert parent.kwargs["text"] == "🟡 Replica and pilot faults, last 6h"
        assert "pd1: 1 replica error" in parent.args[0][1]["text"]["text"]
        assert thread.kwargs["thread_ts"] == FAKE_TS
        assert (await _redis_state(redis)).committed == {}

        mock_post.reset_mock()
        # A second, fault-free window (before the 13:00 digest hour ends it).
        with patch.object(alerter, "DAILY_HOUR_UTC", 24):
            t_quiet = t_posted + timedelta(hours=6)
            await alerter.poll(t_quiet)
        mock_post.assert_not_called()
        assert (await _redis_state(redis)).last_fault_report == t_quiet


async def test_fault_query_failure_does_not_abort_poll(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    alerter = _make_alerter(db, redis)
    state = HealthAlertState(last_fault_report=T0)
    with patch(
        "first_gateway.controllers.workers.health_alerter.worker.recent_faults",
        side_effect=RuntimeError("db down"),
    ):
        await alerter._report_faults(state, T0 + timedelta(hours=6))
    assert state.last_fault_report == T0


# ---------------------------------------------------------------------------
# Slack Web API + threading tests
# ---------------------------------------------------------------------------


def _slack_response(body: dict[str, object]) -> MagicMock:
    resp = MagicMock()
    resp.json.return_value = body
    return resp


async def test_post_message_success_returns_ts(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    """A 200 with ok:true yields the message ts and authenticates with the bot token."""
    alerter = _make_alerter(db, redis)
    with patch.object(alerter.http, "post", new_callable=AsyncMock) as post:
        post.return_value = _slack_response({"ok": True, "ts": FAKE_TS})
        ts = await alerter._post_message([{"type": "section"}], text="hi")

    assert ts == FAKE_TS
    _, kwargs = post.call_args
    assert kwargs["headers"]["Authorization"] == "Bearer xoxb-test-token"
    assert kwargs["json"]["channel"] == "C0TEST"
    assert "thread_ts" not in kwargs["json"]


async def test_post_message_ok_false_returns_none(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    """chat.postMessage returns HTTP 200 even on errors; ok:false is a failure."""
    alerter = _make_alerter(db, redis)
    with patch.object(alerter.http, "post", new_callable=AsyncMock) as post:
        post.return_value = _slack_response({"ok": False, "error": "not_in_channel"})
        ts = await alerter._post_message([{"type": "section"}])

    assert ts is None


async def test_post_message_unconfigured_returns_empty_and_warns_once(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    """No token/channel → treated as success ("") so state advances; no API call."""
    alerter = _make_alerter(db, redis)
    alerter.client_state.settings.health_slack_bot_token = None
    alerter.client_state.settings.health_slack_channel = None

    with patch.object(alerter.http, "post", new_callable=AsyncMock) as post:
        assert await alerter._post_message([{"type": "section"}]) == ""
        assert await alerter._post_message([{"type": "section"}]) == ""
        post.assert_not_called()

    assert alerter._slack_warned is True


async def test_ok_false_blocks_commit(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    """An ok:false parent post leaves staging intact for retry (no commit)."""
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(_sd())

    t0 = datetime(2025, 1, 1, 12, 0, 0, tzinfo=timezone.utc)

    with patch.object(alerter.http, "post", new_callable=AsyncMock) as post:
        post.return_value = _slack_response({"ok": False, "error": "invalid_auth"})
        await alerter.poll(t0)
        await alerter.poll(t0 + timedelta(seconds=301))

    state = await _redis_state(redis)
    assert len(state.committed) == 0
    assert len(state.staging) > 0


async def test_degradation_with_detail_posts_thread(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    """A matured degradation with detail posts the full context as a thread reply."""
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(
            PilotJob(
                name="cl/pilot-job/rec",
                cluster_name="cl",
                walltime_min=60,
                num_nodes=1,
                gpus_per_node=4,
                reconcile_failures=3,
                reconcile_last_error="boom (in PilotJobController.reconcile)",
                reconcile_last_traceback="Traceback ...\ndetail body here",
            )
        )

    t0 = datetime(2025, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
    only_job = [c for c in CHECK_REGISTRY if c.func is check_pilot_job]
    with (
        patch.object(alerter, "_post_message", new_callable=AsyncMock) as mock_post,
        patch(
            "first_gateway.controllers.workers.health_alerter.worker.CHECK_REGISTRY",
            only_job,
        ),
    ):
        mock_post.return_value = FAKE_TS
        await alerter.poll(t0)
        await alerter.poll(t0 + timedelta(seconds=120))

    thread_calls = [c for c in mock_post.call_args_list if "thread_ts" in c.kwargs]
    assert len(thread_calls) == 1
    assert thread_calls[0].kwargs["thread_ts"] == FAKE_TS
    thread_text = thread_calls[0].args[0][0]["text"]["text"]
    assert "detail body here" in thread_text


async def test_check_crash_traceback_threads_under_failure(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    """A crashing check posts its terse error, then its traceback in a thread."""
    alerter = _make_alerter(db, redis)

    with (
        patch.object(alerter, "_post_message", new_callable=AsyncMock) as mock_post,
        patch(
            "first_gateway.controllers.workers.health_alerter.worker.CHECK_REGISTRY",
            [Check(func=_boom_check, group="Other")],
        ),
    ):
        mock_post.return_value = FAKE_TS
        await alerter.poll(datetime(2025, 1, 1, 12, 0, 0, tzinfo=timezone.utc))

    thread_calls = [c for c in mock_post.call_args_list if "thread_ts" in c.kwargs]
    assert len(thread_calls) == 1
    thread_text = thread_calls[0].args[0][0]["text"]["text"]
    assert "kaboom in check" in thread_text
    assert "Traceback" in thread_text


# ---------------------------------------------------------------------------
# Individual check SQL tests
# ---------------------------------------------------------------------------


async def test_check_cluster_health(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(
            Cluster(
                name="cl-bad",
                health_check={"url": "", "debounce": 2},
                health=HealthCheckResult.unhealthy.value,
                health_detail="HTTP 503 (expected 200-299): not ready",
            )
        )

    obs = await check_cluster_health(alerter.client_state)
    unhealthy = [o for o in obs if o.status == "unhealthy"]
    assert unhealthy
    assert unhealthy[0].detail == "HTTP 503 (expected 200-299): not ready"


async def test_check_cluster_health_maintenance_is_info(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(
            Cluster(
                name="cl-maint",
                health_check={"url": "", "debounce": 2},
                health=HealthCheckResult.unhealthy.value,
                maintenance_notice="PM today",
            )
        )

    obs = [
        o
        for o in await check_cluster_health(alerter.client_state)
        if "cl-maint" in o.summary
    ]
    assert [(o.status, o.severity) for o in obs] == [("maintenance", "info")]
    assert "PM today" in obs[0].summary


async def test_check_pilot_job_suppresses_expected_faults_in_maintenance(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        await sess.execute(
            sa.update(Cluster)
            .where(Cluster.name == "cl")
            .values(maintenance_notice="PM today")
        )
        sess.add(
            PilotJob(
                name="cl/pilot-job/maint",
                cluster_name="cl",
                walltime_min=60,
                num_nodes=1,
                gpus_per_node=4,
                reconcile_failures=3,
                reconcile_last_error="timeout connecting to scheduler",
                manager_health=HealthCheckResult.unhealthy.value,
            )
        )

    obs = await check_pilot_job(alerter.client_state)
    assert not [o for o in obs if "/reconcile" in o.key or "/health" in o.key]


async def test_maintenance_suppresses_lost_deployments_and_replicas(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        await sess.execute(
            sa.update(Cluster)
            .where(Cluster.name == "cl")
            .values(maintenance_notice="PM today")
        )
        sess.add(_sd("sd-down"))
        sess.add(
            PilotDeployment(
                name="pd1",
                cluster_name="cl",
                model_name="mdl",
                launch_template_name=LAUNCH_TEMPLATE_NAME,
                router_params={},
                scaling_strategy=None,
                min_replicas=0,
                max_replicas=2,
                launch_spec={},
                state=PilotDeploymentState.failed.value,
                prometheus_scrape_interval_sec=30,
            )
        )
        await sess.flush()
        sess.add(
            PilotReplica(
                name="pd1/replica/abc",
                pilot_deployment_name="pd1",
                state=ReplicaState.error.value,
                reconcile_failures=2,
            )
        )

    client_state = alerter.client_state
    assert await check_static_deployment(client_state) == []
    assert await check_pilot_deployment(client_state) == []
    assert await check_pilot_replica(client_state) == []


_LATCH_PILOT_SYSTEM = {
    "scheduler_adapter": "first_gateway.platforms.schedulers.GraphQLPBSAdapter",
    "job_walltime_min": 60,
    "queue": "prod",
    "account": "TestAcct",
    "max_num_nodes": 10,
    "max_nodes_per_job": 10,
    "gpus_per_node": 4,
    "workdir": "/opt/test/workdir",
    "external_port": 8443,
    "nginx_path": "/usr/sbin/nginx",
    "ip_allowlist": ["192.0.2.10/32"],
    "node_file_env": "PBS_NODEFILE",
    "submit_script_preamble": "#!/bin/bash",
    "pilot_path": "/test/first-pilot",
    "pilot_config_path": "/opt/test/pilot-config.yaml",
    "max_consecutive_pilot_start_failures": 2,
}


async def test_check_pilot_starts_alerts_while_halted(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        sess.add(
            Cluster(
                name="cl-pilot",
                health_check={"url": "", "debounce": 2},
                pilot_system=_LATCH_PILOT_SYSTEM,
                pilot_start_failures=1,
                # Counting is already off during maintenance; the alert stays.
                maintenance_notice="PM today",
            )
        )
        await sess.flush()
        for i, reason in enumerate(["older failure", "latest failure"]):
            sess.add(
                PilotJob(
                    name=f"cl-pilot-job-{i}",
                    cluster_name="cl-pilot",
                    walltime_min=60,
                    num_nodes=1,
                    gpus_per_node=4,
                    failure_reason=reason,
                    deleted_at=datetime.now(timezone.utc),
                )
            )

    assert await check_pilot_starts(alerter.client_state) == []

    async with db.begin() as sess:
        await sess.execute(sa.update(Cluster).values(pilot_start_failures=2))
    (obs,) = await check_pilot_starts(alerter.client_state)
    assert obs.status == "halted"
    assert obs.severity == "crit"
    assert obs.key.endswith("/pilot_starts")
    assert "latest failure" in obs.summary
    assert "reconcile-reset Cluster.cl-pilot" in obs.detail

    async with db.begin() as sess:
        await sess.execute(sa.update(Cluster).values(pilot_start_failures=0))
    assert await check_pilot_starts(alerter.client_state) == []


async def test_check_quarantined_nodes(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    alerter = _make_alerter(db, redis)
    pilot_system = {
        "scheduler_adapter": "first_gateway.platforms.schedulers.GraphQLPBSAdapter",
        "job_walltime_min": 60,
        "queue": "prod",
        "account": "TestAcct",
        "max_num_nodes": 10,
        "max_nodes_per_job": 10,
        "gpus_per_node": 4,
        "workdir": "/opt/test/workdir",
        "external_port": 8443,
        "nginx_path": "/usr/sbin/nginx",
        "ip_allowlist": ["192.0.2.10/32"],
        "node_file_env": "PBS_NODEFILE",
        "node_admission": {
            "checks": ["gpu_count"],
            "on_failure": "pbs_quarantine",
            "environment": "dev",
        },
        "submit_script_preamble": "#!/bin/bash",
        "pilot_path": "/test/first-pilot",
        "pilot_config_path": "/opt/test/pilot-config.yaml",
    }
    async with db.begin() as sess:
        sess.add(
            Cluster(
                name="cl-pilot",
                health_check={"url": "", "debounce": 2},
                pilot_system=pilot_system,
            )
        )

    def job(name: str, **variables: str) -> JobStatusInfo:
        return JobStatusInfo(
            id=f"{name}.pbs",
            name=name,
            state=SchedulerJobState.queued,
            created_at=datetime.now(timezone.utc),
            started_at=None,
            walltime_minutes=60,
            variables={f"FIRST_QUAR_{k}": v for k, v in variables.items()},
        )

    adapter = MagicMock()
    adapter.get_job_statuses = AsyncMock(
        return_value=[
            # The name is truncated: the variables identify the job.
            job(
                "first_quar_dev_x48",
                ENV="dev",
                HOST="x4820c7s3b1n0",
                REASON="gpu_count",
            ),
            job("first_quar_prod_x4820c7s3b1n1", ENV="prod", HOST="x4820c7s3b1n1"),
            job("__FIRST_PILOT_job-1"),
        ]
    )
    with patch(
        "first_gateway.controllers.workers.health_alerter.checks.build_scheduler",
        AsyncMock(return_value=adapter),
    ):
        obs = await check_quarantined_nodes(alerter.client_state)

    assert len(obs) == 1
    assert obs[0].summary == (
        "Cluster cl-pilot: quarantine job first_quar_dev_x48.pbs on host "
        "x4820c7s3b1n0 is queued"
    )
    assert obs[0].status == "queued"
    assert obs[0].severity == "warn"
    assert "Failed checks: gpu_count" in obs[0].detail


async def test_check_static_deployment(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(_sd("sd-bad"))

    obs = await check_static_deployment(alerter.client_state)
    assert len(obs) == 1
    assert obs[0].severity == "crit"


async def test_check_pilot_deployment_state(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(
            PilotDeployment(
                name="pd1",
                cluster_name="cl",
                model_name="mdl",
                launch_template_name=LAUNCH_TEMPLATE_NAME,
                router_params={},
                scaling_strategy=None,
                min_replicas=0,
                max_replicas=2,
                launch_spec={},
                state=PilotDeploymentState.failed.value,
                prometheus_scrape_interval_sec=30,
            )
        )

    obs = await check_pilot_deployment(alerter.client_state)
    state_obs = [o for o in obs if "/state" in o.key]
    assert len(state_obs) == 1
    assert state_obs[0].severity == "crit"


async def test_check_pilot_deployment_degraded_is_silent(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(_pd("pd1", state=PilotDeploymentState.degraded.value))

    assert await check_pilot_deployment(alerter.client_state) == []


async def test_check_pilot_deployment_halted(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(
            PilotDeployment(
                name="pd1",
                cluster_name="cl",
                model_name="mdl",
                launch_template_name=LAUNCH_TEMPLATE_NAME,
                router_params={},
                scaling_strategy=None,
                min_replicas=0,
                max_replicas=2,
                launch_spec={},
                state=PilotDeploymentState.halted.value,
                consecutive_launch_failures=4,
                prometheus_scrape_interval_sec=30,
            )
        )

    obs = await check_pilot_deployment(alerter.client_state)
    state_obs = [o for o in obs if "/state" in o.key]
    assert len(state_obs) == 1
    assert state_obs[0].severity == "crit"
    assert "4 consecutive launch failures" in state_obs[0].summary
    assert "reconcile-reset PilotDeployment.pd1" in state_obs[0].detail


async def test_check_pilot_job_reconcile(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(
            PilotJob(
                name="cl/pilot-job/abc",
                cluster_name="cl",
                walltime_min=60,
                num_nodes=1,
                gpus_per_node=4,
                reconcile_failures=3,
                reconcile_last_error="timeout connecting to scheduler",
            )
        )

    obs = await check_pilot_job(alerter.client_state)
    rec_obs = [o for o in obs if "/reconcile" in o.key]
    assert len(rec_obs) == 1
    assert "timeout" in rec_obs[0].summary


async def test_check_pilot_job_idle(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(
            PilotJob(
                name="cl/pilot-job/idle1",
                cluster_name="cl",
                walltime_min=60,
                num_nodes=1,
                gpus_per_node=4,
                idle_since=datetime(2025, 1, 1, tzinfo=timezone.utc),
            )
        )

    obs = await check_pilot_job(alerter.client_state)
    idle_obs = [o for o in obs if "/idle" in o.key]
    assert len(idle_obs) == 1
    assert idle_obs[0].severity == "info"


async def test_check_pilot_replica_bad_state(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(
            PilotDeployment(
                name="pd1",
                cluster_name="cl",
                model_name="mdl",
                launch_template_name=LAUNCH_TEMPLATE_NAME,
                router_params={},
                scaling_strategy=None,
                min_replicas=0,
                max_replicas=2,
                launch_spec={},
                prometheus_scrape_interval_sec=30,
            )
        )
        await sess.flush()
        sess.add(
            PilotReplica(
                name="pd1/replica/abc",
                pilot_deployment_name="pd1",
                state=ReplicaState.error.value,
                state_message="CUDA OOM",
            )
        )

    obs = await check_pilot_replica(alerter.client_state)
    assert len(obs) == 1
    assert obs[0].severity == "crit"
    assert "CUDA OOM" in obs[0].summary


async def test_check_pilot_replica_reconcile_names_replica_once(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    """Wrapped errors that repeat the replica name are deduped in the summary."""
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(
            PilotDeployment(
                name="pd1",
                cluster_name="cl",
                model_name="mdl",
                launch_template_name=LAUNCH_TEMPLATE_NAME,
                router_params={},
                scaling_strategy=None,
                min_replicas=0,
                max_replicas=2,
                launch_spec={},
                prometheus_scrape_interval_sec=30,
            )
        )
        await sess.flush()
        sess.add(
            PilotReplica(
                name="pd1/replica/abc",
                pilot_deployment_name="pd1",
                state=ReplicaState.terminating.value,
                reconcile_failures=95,
                reconcile_last_error=(
                    "Pilot manager could not stop replica pd1/replica/abc: "
                    "Replica pd1/replica/abc teardown incomplete; still present: "
                    "post-stop hook or verification "
                    "(in ReplicaDrainer._stop_on_manager)"
                ),
            )
        )

    obs = await check_pilot_replica(alerter.client_state)
    assert [o.summary for o in obs] == [
        "PilotReplica pd1/replica/abc: 95 reconcile failures — "
        "Pilot manager could not stop replica: Replica teardown incomplete; "
        "still present: post-stop hook or verification "
        "(in ReplicaDrainer._stop_on_manager)"
    ]


async def test_check_pilot_job_manager_unhealthy(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    """An unhealthy manager names the /status probe rather than repeating itself."""
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(
            PilotJob(
                name="cl/pilot-job/mgr",
                cluster_name="cl",
                walltime_min=60,
                num_nodes=1,
                gpus_per_node=4,
                manager_health=HealthCheckResult.unhealthy.value,
                manager_unhealthy_since=datetime(2025, 1, 1, tzinfo=timezone.utc),
            )
        )

    obs = await check_pilot_job(alerter.client_state)
    health_obs = [o for o in obs if o.key.endswith("/health")]
    assert len(health_obs) == 1
    assert "manager unreachable" in health_obs[0].summary
    assert "/status" in health_obs[0].summary


async def test_check_cluster_health_surfaces_probe_target(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    """An unhealthy cluster with a configured probe URL surfaces it as a hint."""
    alerter = _make_alerter(db, redis)
    async with db.begin() as sess:
        await _seed_parents(sess)
        sess.add(
            Cluster(
                name="cl-probe",
                health_check={"url": "https://cl-probe/health", "debounce": 2},
                health=HealthCheckResult.unhealthy.value,
            )
        )

    obs = await check_cluster_health(alerter.client_state)
    hit = [o for o in obs if o.display_name == "Cluster cl-probe"]
    assert len(hit) == 1
    assert "probing https://cl-probe/health" in hit[0].summary


async def test_check_scheduler_timeout_not_doubled() -> None:
    """A scheduler probe timeout reads as a timeout, not 'failed: failed'."""
    from unittest.mock import patch

    from first_gateway.controllers.workers.health_alerter.checks import _check_scheduler

    adapter = MagicMock()
    adapter.get_job_statuses = AsyncMock(side_effect=TimeoutError())
    with patch(
        "first_gateway.controllers.workers.health_alerter.checks.build_scheduler",
        new=AsyncMock(return_value=adapter),
    ):
        obs = await _check_scheduler(
            MagicMock(), MagicMock(), "cluster/1/scheduler", "sophia"
        )

    assert obs is not None
    assert "timed out" in obs.summary
    assert "scheduler check failed: scheduler check failed" not in obs.summary


async def test_check_scheduler_error_uses_type_name() -> None:
    """A message-less non-timeout error still surfaces its exception type."""
    from unittest.mock import patch

    from first_gateway.controllers.workers.health_alerter.checks import _check_scheduler

    adapter = MagicMock()
    adapter.get_job_statuses = AsyncMock(side_effect=ConnectionResetError())
    with patch(
        "first_gateway.controllers.workers.health_alerter.checks.build_scheduler",
        new=AsyncMock(return_value=adapter),
    ):
        obs = await _check_scheduler(
            MagicMock(), MagicMock(), "cluster/1/scheduler", "tara"
        )

    assert obs is not None
    assert obs.summary.endswith("scheduler check failed: ConnectionResetError")


async def test_check_db_liveness_healthy(
    db: async_sessionmaker[AsyncSession], redis: Redis
) -> None:
    alerter = _make_alerter(db, redis)
    obs = await check_db_liveness(alerter.client_state)
    assert len(obs) == 0


async def test_check_pilot_client_cert_expiry(
    pilot_pki: PilotPKI, tmp_path: Path
) -> None:
    client_state = MagicMock()
    client_state.settings.pilot_client_crt_file = pilot_pki.clients[
        PilotClientRole.control
    ].crt
    assert await check_pilot_client_cert(client_state) == []

    ca_crt, ca_key = gen_ca_pem(name="test-ca")
    crt, _ = generate_client_cert(
        cn=PilotClientRole.control, ca_cert_pem=ca_crt, ca_key_pem=ca_key, days=10
    )
    client_state.settings.pilot_client_crt_file = tmp_path / "expiring.crt"
    client_state.settings.pilot_client_crt_file.write_text(crt)
    [obs] = await check_pilot_client_cert(client_state)
    assert (obs.status, obs.severity) == ("expiring", "warn")


def test_health_reason_prefers_json_detail() -> None:
    resp = httpx.Response(
        503, json={"status": "degraded", "detail": "RouterConfig failed to apply"}
    )
    assert _health_reason(resp) == "RouterConfig failed to apply"
    assert _health_reason(httpx.Response(502, text="<h1>502 Bad Gateway</h1>"))
    assert _health_reason(httpx.Response(500, json={"status": "x"})) == ""
