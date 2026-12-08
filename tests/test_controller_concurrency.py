"""Tests for the Controller tick's per-row reconcile concurrency."""

import asyncio
from typing import ClassVar
from unittest.mock import MagicMock

from sqlalchemy.ext.asyncio import AsyncSession

from first_gateway.controllers.controller import Controller
from first_gateway.controllers.worker import Worker


class _Probe(Controller):
    """Reconciles each uid by sleeping briefly, recording peak overlap."""

    rows: ClassVar[list[int]] = list(range(10))

    def __init__(self) -> None:
        cs = MagicMock()
        cs.db_sessionmaker.return_value.__aenter__.return_value = MagicMock()
        Worker.__init__(self, "probe", cs, MagicMock())
        self.active = 0
        self.peak = 0
        self.done: list[int] = []

    async def list_actionable(self, sess: AsyncSession) -> list[int]:
        return list(self.rows)

    async def _reconcile_one(self, uid: int) -> None:
        self.active += 1
        self.peak = max(self.peak, self.active)
        await asyncio.sleep(0.01)
        self.active -= 1
        self.done.append(uid)

    async def reconcile(self, uid: int) -> None:  # pragma: no cover - unused
        raise AssertionError


async def test_tick_is_serial_by_default() -> None:
    probe = _Probe()
    await probe._tick(MagicMock())

    assert probe.peak == 1
    assert probe.done == _Probe.rows


async def test_tick_overlaps_up_to_max_concurrency() -> None:
    probe = _Probe()
    probe.max_concurrency = 4  # type: ignore[misc]
    hb = MagicMock()
    await probe._tick(hb)

    assert probe.peak == 4
    assert sorted(probe.done) == _Probe.rows
    assert hb.beat.call_count == 2 * len(_Probe.rows)
