import asyncio
import logging
import traceback
from collections import defaultdict
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from typing import Any, ClassVar

import httpx
import sqlalchemy as sa

from first_common.schema.resources.runtime import (
    CommittedAlert,
    HealthAlertState,
    StagedTransition,
)
from first_gateway.controllers.wakeup import WakeupDispatcher
from first_gateway.controllers.worker import Worker
from first_gateway.controllers.workers.health_alerter.checks import (
    CHECK_REGISTRY,
    Check,
)
from first_gateway.controllers.workers.health_alerter.faults import recent_faults
from first_gateway.controllers.workers.health_alerter.redact import Redactor
from first_gateway.controllers.workers.health_alerter.slack import (
    build_alert_blocks,
    build_digest_blocks,
    build_fault_blocks,
    build_thread_blocks,
)
from first_gateway.controllers.workers.health_alerter.types import (
    CheckResult,
    DigestRow,
    FlushPlan,
    Observation,
)
from first_gateway.database.models import (
    Cluster,
    PilotDeployment,
    PilotJob,
    PilotReplica,
    StaticDeployment,
)
from first_gateway.settings import ClientState

SLACK_POST_URL = "https://slack.com/api/chat.postMessage"
logger = logging.getLogger(__name__)


def _count_by(model: Any, parent_col: Any, state_col: Any) -> Any:
    """Live (not soft-deleted) row counts grouped by (parent, state)."""
    return (
        sa.select(parent_col, state_col, sa.func.count())
        .where(model.deleted_at.is_(None))
        .group_by(parent_col, state_col)
    )


def advance(
    state: HealthAlertState,
    observed: list[Observation],
    ran_checks: set[str],
    now: datetime,
    debounce: timedelta,
) -> FlushPlan:
    """Update `state.staging` for this tick and return the matured transitions.

    Mutates only `state.staging` (debounce bookkeeping). `state.committed` is
    left untouched — the caller commits it only after a successful Slack post,
    so a failed post is retried next tick with no double-send.
    """
    observed_keys = {obs.key for obs in observed}

    # Populate all current observed issues
    candidates = {
        o.key: StagedTransition(
            key=o.key,
            status=o.status,
            severity=o.severity,
            summary=o.summary,
            display_name=o.display_name,
            recovery_hint=o.recovery_hint,
            detail=o.detail,
            group=o.group,
            owner=o.owner,
            debounce_s=o.debounce_s,
            first_seen=now,
        )
        for o in observed
    }

    # Populate recoveries (check ran successfully & did not observe issue).
    # Carry the committed alert's human context so the recovery line reads
    # "{resource} recovered after {recovery_hint}" rather than a bare key.
    for key, ca in state.committed.items():
        if key not in observed_keys and ca.owner in ran_checks:
            candidates[key] = StagedTransition(
                key=key,
                status="",
                severity=ca.severity,
                display_name=ca.display_name,
                recovery_hint=ca.recovery_hint,
                group=ca.group,
                owner=ca.owner,
                debounce_s=ca.debounce_s,
                first_seen=now,
            )

    # Stage all new issues, changed statuses, recoveries. A benign change to
    # summary/recovery_hint alone (same status) refreshes the staged detail in
    # place without resetting the debounce timer, so a rising retry count does
    # not re-alert.
    for key, cand in candidates.items():
        existing = state.staging.get(key)
        if existing is None or existing.status != cand.status:
            state.staging[key] = cand
        else:
            state.staging[key] = cand.model_copy(
                update={"first_seen": existing.first_seen}
            )

    # Unstage entries that no longer represent a real transition:
    for key in list(state.staging):
        staged = state.staging[key]
        committed = state.committed.get(key)
        committed_status = committed.status if committed else ""
        if staged.status == committed_status:
            # Flapped back to what Slack already believes. If the underlying
            # resource is still observed (same status, but e.g. a higher retry
            # count), refresh the committed human context so a later recovery
            # line reports the latest detail — without re-alerting.
            if committed is not None and key in observed_keys:
                committed.summary = staged.summary
                committed.recovery_hint = staged.recovery_hint
                committed.detail = staged.detail
            del state.staging[key]
        elif (
            key not in observed_keys
            and committed is None
            and staged.owner in ran_checks
        ):
            # The problem resolved itself before we alerted Slack
            del state.staging[key]

    # Return matured transitions (held steady past the debounce window). A
    # transition may set its own debounce (e.g. flappy health checks use a
    # longer window); otherwise the worker default applies.
    def _matured(s: StagedTransition) -> bool:
        window = timedelta(seconds=s.debounce_s) if s.debounce_s else debounce
        return (now - s.first_seen) >= window

    matured = [s for s in state.staging.values() if _matured(s)]
    return FlushPlan(
        degradations=[s for s in matured if s.status != ""],
        recoveries=[s for s in matured if s.status == ""],
    )


class HealthAlerter(Worker):
    """Emits Slack health alerts (degradations, recoveries, fault advisory,
    daily digest)."""

    poll_interval = 120.0
    wakeup_channels: ClassVar[list[Any]] = []

    DEBOUNCE_S = 110.0
    CHECK_TIMEOUT_S = 30.0
    DAILY_HOUR_UTC = 13
    FAULT_REPORT_INTERVAL = timedelta(hours=6)

    def __init__(
        self,
        name: str,
        client_state: ClientState,
        wakeup_dispatcher: WakeupDispatcher,
        *,
        restart_backoff: float = 1.0,
        max_backoff: float = 30.0,
        heartbeat_timeout: float = 300.0,
    ) -> None:
        super().__init__(
            name,
            client_state,
            wakeup_dispatcher,
            restart_backoff=restart_backoff,
            max_backoff=max_backoff,
            heartbeat_timeout=heartbeat_timeout,
        )
        self.http = httpx.AsyncClient(timeout=10.0)
        self._slack_warned = False
        self._redactor = Redactor.from_settings(client_state.settings)

    async def run(self) -> None:
        hb = self.register_heartbeat("poll")
        while True:
            hb.beat()
            await self.poll()
            await self.wait_for_wake()

    async def _safe(self, check: Check) -> CheckResult:
        """Run one check, stamping owner + group onto each Observation."""
        name = check.func.__name__
        try:
            raw = await asyncio.wait_for(
                check.func(self.client_state), timeout=self.CHECK_TIMEOUT_S
            )
            observations = [replace(o, owner=name, group=check.group) for o in raw]
            return CheckResult(
                name, success=True, error_msg=None, observations=observations
            )
        except Exception as e:
            logger.exception("health check %s failed", name)
            return CheckResult(
                name,
                success=False,
                error_msg=str(e) or type(e).__name__,
                observations=[],
                detail=traceback.format_exc(),
            )

    async def _post_message(
        self,
        blocks: list[dict[str, Any]],
        *,
        thread_ts: str | None = None,
        text: str | None = None,
    ) -> str | None:
        """Post one message via chat.postMessage.

        Returns the message ``ts`` on success (used as a thread anchor), ``""``
        when Slack is not configured (treated as success so the state machine
        still advances), or ``None`` on a real send failure (the caller must not
        commit, so it is retried next tick with no double-send).
        """
        settings = self.client_state.settings
        token = settings.health_slack_bot_token
        channel = settings.health_slack_channel
        if not token or not channel:
            if not self._slack_warned:
                logger.info(
                    "health_slack_bot_token/channel not configured; skipping Slack post"
                )
                self._slack_warned = True
            return ""

        # The one choke point for Slack: every header, summary and thread
        # detail is redacted here, whichever check produced it.
        payload: dict[str, Any] = {
            "channel": channel,
            "blocks": self._redactor.redact_blocks(blocks),
        }
        if text is not None:
            payload["text"] = self._redactor.redact(text)
        if thread_ts is not None:
            payload["thread_ts"] = thread_ts
        try:
            resp = await self.http.post(
                SLACK_POST_URL,
                json=payload,
                headers={"Authorization": f"Bearer {token.get_secret_value()}"},
            )
            # chat.postMessage returns HTTP 200 even on API errors; the real
            # outcome is the JSON body's `ok` field.
            body = resp.json()
            if body.get("ok"):
                return str(body["ts"])
            logger.warning("Slack chat.postMessage failed: %s", body.get("error", body))
            return None
        except Exception:
            logger.warning("Slack chat.postMessage POST failed", exc_info=True)
            return None

    def _header_text(self, blocks: list[dict[str, Any]]) -> str | None:
        """The header block's text, used as the notification/a11y fallback."""
        for block in blocks:
            if block.get("type") == "header":
                text = block["text"]["text"]
                return str(text)
        return None

    async def _post_thread(
        self, thread_ts: str, details: list[tuple[str, str]]
    ) -> None:
        """Best-effort: post full context as a reply under a parent alert.

        The parent already landed, so a thread failure is logged and swallowed
        rather than blocking the commit.
        """
        blocks = build_thread_blocks(details)
        if blocks:
            await self._post_message(blocks, thread_ts=thread_ts, text="Details")

    async def poll(self, now: datetime | None = None) -> None:
        now = now or datetime.now(timezone.utc)

        # 1. Run all checks concurrently and collect observations.
        results = await asyncio.gather(*[self._safe(c) for c in CHECK_REGISTRY])
        ran_checks = {r.check_function for r in results if r.success}
        observed = [obs for r in results for obs in r.observations]

        # 2. Read state, advance the debounce machine.
        state = await self.client_state.redis_repo.get_health_alert_state()
        plan = advance(
            state, observed, ran_checks, now, timedelta(seconds=self.DEBOUNCE_S)
        )

        # 3. Flush matured transitions. info-level transitions (offline, idle)
        # are digest-only: they are committed so the daily digest reflects them,
        # but never posted in real time. Only warn/crit transitions ping Slack.
        visible_degradations = [d for d in plan.degradations if d.severity != "info"]
        visible_recoveries = [r for r in plan.recoveries if r.severity != "info"]
        if visible_degradations or visible_recoveries:
            blocks = build_alert_blocks(visible_degradations, visible_recoveries, [])
            ts = await self._post_message(blocks, text=self._header_text(blocks))
            if ts is not None:
                self._commit(state, plan)
                detail_by_key = {o.key: o.detail for o in observed if o.detail}
                if ts:
                    details = [
                        (d.summary, detail_by_key[d.key])
                        for d in visible_degradations
                        if d.key in detail_by_key
                    ]
                    await self._post_thread(ts, details)
        elif plan.degradations or plan.recoveries:
            # Only silent info transitions matured — commit without posting.
            self._commit(state, plan)

        # 4. Flush check-execution failures (new or changed error messages).
        await self._flush_failed_checks(state, results)

        # 5. Periodic advisory of faults healed by replacement.
        await self._report_faults(state, now)

        # 6. Daily digest.
        today = now.strftime("%Y-%m-%d")
        if now.hour >= self.DAILY_HOUR_UTC and state.last_daily_report != today:
            blocks = await self._build_daily_digest(observed, state.committed)
            if (
                await self._post_message(blocks, text=self._header_text(blocks))
                is not None
            ):
                state.last_daily_report = today

        # 7. Persist.
        await self.client_state.redis_repo.set_health_alert_state(state)

    @staticmethod
    def _commit(state: HealthAlertState, plan: FlushPlan) -> None:
        """Apply a flushed plan to committed state and clear its staging entries."""
        for staged in plan.recoveries:
            state.staging.pop(staged.key, None)
            state.committed.pop(staged.key, None)

        for staged in plan.degradations:
            state.staging.pop(staged.key, None)
            state.committed[staged.key] = CommittedAlert(
                key=staged.key,
                status=staged.status,
                severity=staged.severity,
                summary=staged.summary,
                display_name=staged.display_name,
                recovery_hint=staged.recovery_hint,
                detail=staged.detail,
                group=staged.group,
                owner=staged.owner,
                debounce_s=staged.debounce_s,
            )

    async def _flush_failed_checks(
        self, state: HealthAlertState, results: list[CheckResult]
    ) -> None:
        to_report: list[tuple[str, str]] = []
        detail_by_fn: dict[str, str] = {}
        for r in results:
            if not r.success and r.error_msg:
                if state.reported_failures.get(r.check_function) != r.error_msg:
                    to_report.append((r.check_function, r.error_msg))
                    if r.detail:
                        detail_by_fn[r.check_function] = r.detail
            elif r.success:
                state.reported_failures.pop(r.check_function, None)

        if to_report:
            blocks = build_alert_blocks([], [], to_report)
            ts = await self._post_message(blocks, text=self._header_text(blocks))
            if ts is not None:
                for fn, msg in to_report:
                    state.reported_failures[fn] = msg
                if ts:
                    details = [
                        (fn, detail_by_fn[fn])
                        for fn, _ in to_report
                        if fn in detail_by_fn
                    ]
                    await self._post_thread(ts, details)

    async def _report_faults(self, state: HealthAlertState, now: datetime) -> None:
        """Post the faults since the last report, at most once per interval.

        A window without faults closes silently. On a failed query or post it
        stays open, so the next tick retries and covers the same faults.
        """
        since = state.last_fault_report
        if since is None:
            # First run: start the window here rather than report old faults.
            state.last_fault_report = now
            return
        if now - since < self.FAULT_REPORT_INTERVAL:
            return
        try:
            faults = await recent_faults(self.client_state, since, now)
        except Exception:
            # Must not abort the poll: alerts already posted this tick would go
            # unrecorded and be sent again.
            logger.exception("fault advisory query failed")
            return
        if faults:
            hours = round((now - since).total_seconds() / 3600)
            blocks = build_fault_blocks(faults, hours)
            ts = await self._post_message(blocks, text=self._header_text(blocks))
            if ts is None:
                return
            if ts:
                await self._post_thread(ts, [(f.summary, f.detail) for f in faults])
        state.last_fault_report = now

    async def _build_daily_digest(
        self, observed: list[Observation], committed: dict[str, CommittedAlert]
    ) -> list[dict[str, Any]]:
        """Snapshot: every cluster/deployment by name with child status counts,
        plus this tick's open issues (reuses checks) and committed degradations."""
        job_counts: dict[str, dict[str, int]] = defaultdict(dict)
        replica_counts: dict[str, dict[str, int]] = defaultdict(dict)
        async with self.client_state.db_sessionmaker() as sess:
            for cluster_name, state, n in await sess.execute(
                _count_by(PilotJob, PilotJob.cluster_name, PilotJob.scheduler_state)
            ):
                job_counts[cluster_name][state] = n
            for dep_name, state, n in await sess.execute(
                _count_by(
                    PilotReplica, PilotReplica.pilot_deployment_name, PilotReplica.state
                )
            ):
                replica_counts[dep_name][state] = n

            # Omit job counts for clusters that never run pilot jobs.
            clusters = [
                DigestRow(
                    name,
                    health,
                    job_counts.get(name) or ({} if pilot_system else None),
                )
                for name, health, pilot_system in await sess.execute(
                    sa.select(Cluster.name, Cluster.health, Cluster.pilot_system)
                )
            ]
            deployments = [
                DigestRow(name, state, replica_counts[name])
                for name, state in await sess.execute(
                    sa.select(PilotDeployment.name, PilotDeployment.state)
                )
            ] + [
                DigestRow(name, health)
                for name, health in await sess.execute(
                    sa.select(StaticDeployment.name, StaticDeployment.health)
                )
            ]

        issues_by_group: dict[str, int] = defaultdict(int)
        for o in observed:
            issues_by_group[o.group] += 1

        current_degradations = {
            k: (ca.summary or f"{ca.display_name or k}: {ca.status}")
            for k, ca in committed.items()
        }
        return build_digest_blocks(
            clusters, deployments, issues_by_group, current_degradations
        )
