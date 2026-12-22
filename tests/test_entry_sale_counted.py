"""
Wave 3 T1: what the entry path's emergency close sold is written on its row (close_fill_qty) before anything else,
so nobody ever sells for the row again what is no longer ours.
"""
import asyncio
import threading
from decimal import Decimal

import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, err_status, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_pool import FakeDB, FakePool
from tests.test_entry_kill_recovery import (WALLET, _clean, exchange_calls, make_signal, make_user,  # noqa: F401
                                            recover, rows)

import follower_guard
import hosted_trading_loop as htl

QTY = 4000.0        # 2% of 10000 over a 0.05 stop distance


@pytest.fixture
def db():
    return FakeDB()


@pytest.fixture(autouse=True)
def _no_holds():
    htl.unproven_sales.clear()
    yield
    htl.unproven_sales.clear()


def is_leg(args, leg):
    return 'trigger' in args[5] and args[5]['trigger']['tpsl'] == leg


def reject(venue, leg):
    venue.script('order', lambda *a: err_status('nope') if is_leg(a, leg) else NotImplemented)


def is_close(a):
    return 'limit' in a[5] and bool(a[6])


def sales(venue):
    return [a for n, a in exchange_calls(venue) if n == 'order' and is_close(a)]


async def enter(db, venue, creds):
    loop = htl.HostedTradingLoop(FakePool(db))
    return await loop.execute_trade(make_user(db, creds), make_signal(db))


def the_row(db):
    [row] = rows(db)
    return row


@pytest.mark.parametrize('leg,mode', [('sl', 'enforce'), ('tp', 'shadow')])
async def test_a_sold_out_entry_is_counted_and_a_customers_rebuy_survives(leg, mode, db, venue, creds, notes,
                                                                          fast_sleep, monkeypatch):
    monkeypatch.setenv('GUARDIAN_MODE', mode)
    reject(venue, leg)
    assert await enter(db, venue, creds) is False
    row = the_row(db)
    assert float(row['close_fill_qty']) == QTY and venue.szi(WALLET, 'ADA') == 0
    sold = len(sales(venue))
    venue.set_position(WALLET, 'ADA', QTY, 0.5)                       # the customer buys the same size at once
    await recover(db, venue, mode, db.now())
    assert venue.szi(WALLET, 'ADA') == QTY and len(sales(venue)) == sold


async def test_an_unproven_rung_holds_the_row(db, venue, creds, notes, fast_sleep, monkeypatch):
    reject(venue, 'sl')
    venue.script('order', lambda *a: TimeoutError('read timed out') if is_close(a) else NotImplemented)
    venue.script('query_order_by_cloid', lambda user, cloid: TimeoutError('unreadable')
                 if venue.szi(WALLET, 'ADA') and len(sales(venue)) else NotImplemented)
    monkeypatch.setattr(htl.ou, 'RESOLVE_PAST_EXPIRY_MS', -10 ** 9, raising=False)
    assert await enter(db, venue, creds) is False
    assert htl.sale_held(the_row(db)['id'])


async def test_a_failed_count_is_alarmed_held_and_written_later_once(db, venue, creds, notes, fast_sleep):
    import position_guardian as pg
    reject(venue, 'sl')
    db.fail_next.append(('hle:entry_sold', OSError('db gone')))
    assert await enter(db, venue, creds) is False
    row = the_row(db)
    assert not row.get('close_fill_qty') and htl.sale_held(row['id'])
    assert htl.unproven_sales[row['id']][1] == QTY
    assert db.errors('SALE_NOT_COUNTED')
    assert any(t.startswith('SALE_NOT_COUNTED') and level == 'error' for t, level, _ in notes)
    g = pg.HLPositionGuardian(FakePool(db))
    try:
        await g._retry_sold()
        await g._retry_sold()
    finally:
        g._pool.shutdown(wait=False)
    assert float(row['close_fill_qty']) == QTY


async def test_a_cancel_while_the_close_order_is_in_its_thread_is_still_counted(db, venue, creds, notes):
    reject(venue, 'sl')
    inside, release = threading.Event(), threading.Event()

    def slow(*a):
        if not is_close(a):
            return NotImplemented
        inside.set()
        release.wait(10)
        return NotImplemented
    venue.script('order', slow)
    loop = htl.HostedTradingLoop(FakePool(db))
    user = make_user(db, creds)
    task = asyncio.ensure_future(loop.execute_trade(user, make_signal(db)))
    while not inside.is_set():
        await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert follower_guard.is_inflight(user['id'])                    # nobody else sells while the sale runs
    release.set()
    for _ in range(500):
        if not follower_guard.is_inflight(user['id']):
            break
        await asyncio.sleep(0.01)
    assert float(the_row(db)['close_fill_qty']) == QTY and not follower_guard.is_inflight(user['id'])
