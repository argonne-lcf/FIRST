import asyncio
import logging
from abc import abstractmethod
from time import monotonic
from typing import ClassVar

from prometheus_client import Counter, Gauge, Histogram
from sqlalchemy.ext.asyncio import AsyncSession

from ..database.models import ResourceRow
from .worker import Heartbeat, Worker

logger = logging.getLogger(__name__)

# -- Prometheus metrics --

RECONCILE_TOTAL = Counter(
    "controller_reconcile_total",
    "Total reconcile attempts by outcome",
    ["controller", "outcome"],
)
RECONCILE_DURATION = Histogram(
    "controller_reconcile_duration_seconds",
    "Duration of individual reconcile calls",
    ["controller"],
)
POLL_USED_FRACTION = Gauge(
    "controller_poll_interval_used_fraction",
    "Fraction of poll interval spent reconciling",
    ["controller"],
)
ACTIONABLE_ROWS = Gauge(
    "controller_actionable_rows",
    "Number of actionable rows found by list_actionable",
    ["controller"],
)
SECONDS_SINCE_RESYNC = Gauge(
    "controller_seconds_since_last_resync",
    "Seconds since the last full resync completed",
    ["controller"],
)


class StaleReconcile(Exception):
    """Raised by reconcile() when a premised update matches zero rows.

    The framework counts this as a normal (non-failing) outcome and
    increments the ``stale`` counter without recording a failure.
    """


class ExpectedReconcileFailure(Exception):
    """Raised by reconcile() for a failure that is expected in context, such as
    an unreachable pilot on a cluster under maintenance.

    Recorded with the usual backoff, but logged at INFO without a traceback.
    """


class Controller(Worker):
    """Worker subclass that polls Postgres for actionable rows, calls
    reconcile() on each, and sleeps until either the poll_interval
    elapses or a wakeup notification arrives.

    Subclasses set ``resource_type`` and implement ``list_actionable``
    and ``reconcile``.
    """

    resource_type: ClassVar[type[ResourceRow]]
    max_backoff_seconds: ClassVar[float] = 3600.0
    # How many rows one tick reconciles at once. Serial by default; raise it
    # only where reconcile() is safe to overlap across distinct rows and spends
    # its time waiting on slow I/O.
    max_concurrency: ClassVar[int] = 1

    @abstractmethod
    async def reconcile(self, uid: int) -> None: ...

    @abstractmethod
    async def list_actionable(self, sess: AsyncSession) -> list[int]: ...

    # -- reconcile loop --

    async def run(self) -> None:
        hb = self.register_heartbeat("reconcile")
        last_tick_end = monotonic()

        while True:
            SECONDS_SINCE_RESYNC.labels(self.name).set(monotonic() - last_tick_end)
            hb.beat()

            tick_start = monotonic()
            await self._tick(hb)
            last_tick_end = monotonic()

            POLL_USED_FRACTION.labels(self.name).set(
                (last_tick_end - tick_start) / self.poll_interval
            )

            await self.wait_for_wake()

    async def _tick(self, hb: Heartbeat) -> None:
        async with self.client_state.db_sessionmaker() as sess:
            ids = await self.list_actionable(sess)

        ACTIONABLE_ROWS.labels(self.name).set(len(ids))

        if self.max_concurrency <= 1:
            for uid in ids:
                hb.beat()
                await self._reconcile_one(uid)
            return

        # A slot frees at least once per reconcile, so beating on entry and
        # exit keeps the heartbeat within a single reconcile's duration.
        slots = asyncio.Semaphore(self.max_concurrency)

        async def reconcile_in_slot(uid: int) -> None:
            async with slots:
                hb.beat()
                await self._reconcile_one(uid)
                hb.beat()

        async with asyncio.TaskGroup() as tg:
            for uid in ids:
                tg.create_task(reconcile_in_slot(uid))

    async def _reconcile_one(self, uid: int) -> None:
        t0 = monotonic()
        try:
            await self.reconcile(uid)
        except StaleReconcile:
            outcome = "stale"
            logger.warning("%s: reconcile uid=%d stale", self.name, uid)
        except ExpectedReconcileFailure as exc:
            outcome = "failure"
            logger.info("%s: reconcile uid=%d failed: %s", self.name, uid, exc)
            await self._record_failure(uid, exc)
        except Exception as exc:
            outcome = "failure"
            logger.exception("%s: reconcile uid=%d failed", self.name, uid)
            await self._record_failure(uid, exc)
        else:
            outcome = "success"
            await self._record_success(uid)
        finally:
            RECONCILE_TOTAL.labels(self.name, outcome).inc()
            RECONCILE_DURATION.labels(self.name).observe(monotonic() - t0)

    async def _record_success(self, uid: int) -> None:
        async with self.client_state.db_sessionmaker.begin() as sess:
            await self.resource_type.reset_reconcile_state(sess, uid)

    async def _record_failure(self, uid: int, exc: Exception) -> None:
        async with self.client_state.db_sessionmaker.begin() as sess:
            await self.resource_type.record_failure(
                sess, uid, exc, self.failure_site(exc)
            )
