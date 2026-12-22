"""
position_guardian for wave 3: T4 (a stop send that hangs is alarmed) and T8 (the guardian by kind: a BNB hold has a
stop and no take profit, is sold by price only on a fresh mark past it, and each coin is busy on its own).
"""
import asyncio
import threading

import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (fixtures)
from tests.fakes.fake_pool import FakePool
from tests.test_position_guardian import WALLET, bracket, open_row, run_pass

from tests.fakes.fake_hold import HoldDB

import position_guardian as pg


@pytest.fixture
def db():
    return HoldDB()


@pytest.fixture
def g(venue, db, creds, notes, fast_sleep):
    guardian = pg.HLPositionGuardian(FakePool(db))
    guardian.world = fake_hl.World(guardian, db, venue)
    db.add_user(7, encrypt=creds)
    yield guardian
    guardian._pool.shutdown(wait=False)


# ================================================================ T4: a stop send that hangs
def _hang(venue, release, entered):
    def order(*args):
        entered.set()
        release.wait(20)
        return NotImplemented
    venue.script('order', order, times=1)


async def _until(cond, seconds=10.0):
    loop = asyncio.get_running_loop()
    end = loop.time() + seconds
    while not cond():
        assert loop.time() < end, 'timed out'
        await asyncio.wait({loop.create_future()}, timeout=0.01)     # asyncio.sleep is patched


def _naked_row(g, db, venue):
    tp = venue.add_order(WALLET, 'ADA', 'A', 4000, 0.55, 'Take Profit Limit')
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    return open_row(g, db, sl_order_id=None, tp_order_id=str(tp))


@pytest.mark.parametrize('cancel_caller', [False, True])
async def test_a_stuck_stop_send_is_alarmed_once_and_never_resent(g, db, venue, monkeypatch, cancel_caller):
    monkeypatch.setattr(pg, 'SEND_STUCK_S', 0.1)
    _naked_row(g, db, venue)
    release, entered = threading.Event(), threading.Event()
    _hang(venue, release, entered)
    caller = asyncio.ensure_future(run_pass(g))
    try:
        await _until(entered.is_set)
        if cancel_caller:
            caller.cancel()
            await asyncio.wait({caller})
        await _until(lambda: db.errors('GUARDIAN_SL_SEND_STUCK'))
        await asyncio.wait({caller}, timeout=0.3)
        assert len(db.errors('GUARDIAN_SL_SEND_STUCK')) == 1 and len(venue.order_calls()) == 1
    finally:
        release.set()
        await asyncio.wait({caller})
        await asyncio.wait(set(g._sending.values()) or {caller})


async def test_a_quick_stop_send_raises_no_stuck_alarm(g, db, venue, monkeypatch):
    monkeypatch.setattr(pg, 'SEND_STUCK_S', 0.1)
    _naked_row(g, db, venue)
    await run_pass(g)
    await asyncio.wait({asyncio.get_running_loop().create_future()}, timeout=0.3)
    assert len(venue.order_calls()) == 1 and not db.errors('GUARDIAN_SL_SEND_STUCK')
