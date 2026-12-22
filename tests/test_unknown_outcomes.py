"""
Parity 1.4: SL, TP and close orders settle an unknown outcome by their client order id. Never two stops by accident
without one being cancelled, never a close over a stop that may rest, never more sold than the row's share (ATTACK 1:
a close order is committed on its job before it is sent and its fill is counted exactly once).
"""
import ast
import asyncio
import itertools
import os
import time

import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_close import CloseDB
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_pool import FakePool
from tests.test_entry_kill_recovery import (WALLET, _clean, end_state_problems, guardian, make_signal,  # noqa: F401
                                            make_user, rows, tick)
from tests.test_master_close import arm, clog, close_orders, wallet  # noqa: F401  (clog: pytest fixture)

import hl_orders
import hosted_trading_loop as htl
import order_utils

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class Kill(BaseException):
    pass


@pytest.fixture
def db():
    return CloseDB()


@pytest.fixture
def quick_expiry(monkeypatch):
    clock = itertools.count(time.time(), 3.0)
    monkeypatch.setattr(order_utils, '_wall', lambda: next(clock))
    monkeypatch.setattr(order_utils, '_thread_sleep', lambda s: None)


@pytest.fixture
def loop(venue, db, creds, notes, fast_sleep, clog):
    return htl.HostedTradingLoop(FakePool(db))


def on_leg(venue, leg, fn, times=None):
    """fn(*order_args) for the orders of one leg: 'sl' | 'tp' | 'close'."""
    def order(a, c, b, sz, px, ot, ro):
        this = ot['trigger']['tpsl'] if 'trigger' in ot else 'close' if ro else 'ioc'
        return fn(a, c, b, sz, px, ot, ro) if this == leg else NotImplemented
    venue.script('order', order, times=times)


def faulted(venue, leg, kind, times=1):
    left = [times]

    def fault(*args):
        if left[0]:
            left[0] -= 1
            venue.fault(kind)
        return NotImplemented
    on_leg(venue, leg, fault)


def stops(venue, w=WALLET):
    return [o for o in venue.orders(w) if o['orderType'] == 'Stop Market']


def sent(venue, leg):
    return [a for a in venue.order_calls()
            if (a[5]['trigger']['tpsl'] if 'trigger' in a[5] else 'close' if a[6] else 'ioc') == leg]


async def drain():
    for _ in range(200):
        if not order_utils._BACKGROUND_TASKS:
            return
        await asyncio.sleep(0)
    await asyncio.wait(set(order_utils._BACKGROUND_TASKS), timeout=5)


async def enter(loop, db, creds):
    return await loop.execute_trade(make_user(db, creds), make_signal(db))


# ================================================================ SL / TP on the entry path
async def test_an_sl_accepted_but_raised_rests_once_and_is_on_the_row(loop, db, venue, creds):
    faulted(venue, 'sl', 'accepted_then_raised')
    assert await enter(loop, db, creds) is True
    [stop] = stops(venue)
    assert len(sent(venue, 'sl')) == 1 and rows(db)[0]['sl_order_id'] == str(stop['oid'])
    assert end_state_problems(db, venue, 'BUY') == []


async def test_an_sl_that_cannot_be_read_is_never_re_sent_and_never_closed_over(loop, db, venue, creds, notes):
    faulted(venue, 'sl', 'accepted_then_raised')
    venue.script('query_order_by_cloid', lambda *a: ConnectionError('down'))
    assert await enter(loop, db, creds) is False
    assert len(sent(venue, 'sl')) == 1 and sent(venue, 'close') == [] and len(stops(venue)) == 1
    assert [r['status'] for r in rows(db)] == ['needs_recovery'] and venue.szi(WALLET, 'ADA') == 4000.0
    assert db.errors('SL_PLACE_UNKNOWN') and any(t == 'SL_PLACE_UNKNOWN (HL)' for t, _, _ in notes)


async def test_an_sl_not_there_yet_is_sent_again_at_once_and_the_old_one_cancelled(loop, db, venue, creds,
                                                                                     fast_sleep):
    faulted(venue, 'sl', 'landed_late')
    landed = []

    def arrives_first(*a):                                   # the first stop arrives after all, before its expiry
        venue.land_late()
        landed.append(len(stops(venue)))
        return NotImplemented
    venue.script('cancel_by_cloid', arrives_first)
    assert await enter(loop, db, creds) is True
    assert len(sent(venue, 'sl')) == 2
    await drain()
    assert landed == [2] and max(fast_sleep) > 5             # cancelled only after its expiry + 5 s
    [stop] = stops(venue)
    assert rows(db)[0]['sl_order_id'] == str(stop['oid'])
    cancels = [a[2] for t, n, a in venue.calls if n == 'cancel_by_cloid']
    assert [(c.leg, c.sequence) for c in map(hl_orders.parse_cloid, cancels)] == [(hl_orders.Leg.SL, 1)]


async def test_three_stops_that_never_land_close_the_position_then_cancel_them(loop, db, venue, creds):
    faulted(venue, 'sl', 'never_landed', times=3)
    assert await enter(loop, db, creds) is False
    await drain()
    assert len(sent(venue, 'sl')) == 3 and venue.szi(WALLET, 'ADA') == 0.0
    assert len([1 for _, n, _ in venue.calls if n == 'cancel_by_cloid']) == 3


async def test_a_customer_stop_appearing_in_the_timeout_is_not_adopted(loop, db, venue, creds):
    theirs = []

    def timeout(account, *a):
        if not theirs:
            theirs.append(venue.add_order(account, 'ADA', 'A', 4000.0, 0.45, 'Stop Market'))
            return TimeoutError('read')
        return NotImplemented
    on_leg(venue, 'sl', timeout)
    assert await enter(loop, db, creds) is True
    assert rows(db)[0]['sl_order_id'] not in (None, str(theirs[0])) and len(stops(venue)) == 2


async def test_a_tp_whose_status_cannot_be_read_is_cancelled_by_cloid(loop, db, venue, creds, monkeypatch):
    monkeypatch.setenv('GUARDIAN_MODE', 'enforce')
    faulted(venue, 'tp', 'accepted_then_raised')
    venue.script('query_order_by_cloid', lambda *a: ConnectionError('down'))
    assert await enter(loop, db, creds) is True
    await drain()
    assert len(sent(venue, 'tp')) == 1 and [o['orderType'] for o in venue.orders(WALLET)] == ['Stop Market']
    assert rows(db)[0]['tp_order_id'] is None


async def test_the_guardian_adopts_by_cloid_not_by_level(db, venue, creds, notes, fast_sleep):
    """A customer's stop at our exact level and size appears while our SL times out."""
    make_user(db, creds)
    g, world = guardian(db, venue)
    row = db.add_position(user_id=7, status='open', side='BUY', quantity=4000.0, target_sl=0.45, target_tp=0.55,
                          entry_order_id='555', opened_at=world.t)
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    venue.add_order(WALLET, 'ADA', 'A', 4000.0, 0.55, 'Take Profit Limit')
    theirs = []

    def timeout(account, *a):
        if not theirs:
            theirs.append(venue.add_order(account, 'ADA', 'A', 4000.0, 0.45, 'Stop Market'))
            return TimeoutError('read')
        return NotImplemented
    on_leg(venue, 'sl', timeout)
    world.advance(200)
    await tick(g, 'enforce', full=True)
    g._pool.shutdown(wait=False)
    assert db.positions[row['id']]['sl_order_id'] not in (None, str(theirs[0]))
    assert theirs[0] in [o['oid'] for o in venue.orders(WALLET)]


async def test_the_guardian_gives_a_tp_three_attempts(db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    sl = venue.add_order(WALLET, 'ADA', 'A', 4000.0, 0.45, 'Stop Market')
    row = db.add_position(user_id=7, status='open', side='BUY', quantity=4000.0, target_sl=0.45, target_tp=0.55,
                          entry_order_id='555', sl_order_id=str(sl), opened_at=world.t)
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    on_leg(venue, 'tp', lambda *a: fake_hl.err_status('busy'), times=2)
    world.advance(200)
    await tick(g, 'enforce', full=True)
    g._pool.shutdown(wait=False)
    assert len(sent(venue, 'tp')) == 3 and db.positions[row['id']]['tp_order_id'] is not None


# ================================================================ closes
async def test_a_share_close_whose_rung_fills_but_raises_never_sells_more_than_the_share(loop, db, venue, creds,
                                                                                        clog):
    row, sl, _, _ = arm(db, venue, creds, venue_qty=150.0)
    faulted(venue, 'close', 'accepted_then_raised')
    await loop.process_close_jobs()
    await loop.process_close_jobs()
    assert sum(a[3] for a in close_orders(venue)) == 100.0 and venue.szi(wallet(7), 'ADA') == 50.0
    assert db.positions[row['id']]['close_fill_qty'] == 100.0 and db.positions[row['id']]['exit_hint'] == 'TIME'
    assert db.job(row['id'])['status'] == 'done' and db.job(row['id'])['pending_cloid'] is None


async def test_a_close_that_filled_but_raised_and_is_flat_is_ok(venue, db, creds, notes, fast_sleep):
    venue.set_position(WALLET, 'ADA', 100.0, 0.5)
    faulted(venue, 'close', 'accepted_then_raised')
    ex, info = fake_hl.Exchange(fake_hl.Account.from_key('k'), account_address=WALLET), fake_hl.Info(skip_ws=True)
    ok, oid = await htl.hl_close_with_verification(ex, info, WALLET, 'ADA', False, 100.0, round)
    assert ok is True and oid is not None and len(sent(venue, 'close')) == 1
    assert not any(t == 'EMERGENCY_CLOSE_FAILED' for t, _, _ in notes)


async def test_an_unresolved_rung_stops_the_ladder(venue, db, creds, notes, fast_sleep):
    venue.set_position(WALLET, 'ADA', 100.0, 0.5)
    faulted(venue, 'close', 'never_landed')
    venue.script('query_order_by_cloid', lambda *a: ConnectionError('down'))
    ex, info = fake_hl.Exchange(fake_hl.Account.from_key('k'), account_address=WALLET), fake_hl.Info(skip_ws=True)
    ok, _ = await htl.hl_close_with_verification(ex, info, WALLET, 'ADA', False, 100.0, round)
    assert ok is False and len(sent(venue, 'close')) == 1


@pytest.mark.parametrize('venue_qty', [100.0, 150.0])
async def test_attack1_a_lost_reply_with_status_down_sells_once_and_counts_once(venue_qty, loop, db, venue, creds,
                                                                              notes):
    row, sl, _, _ = arm(db, venue, creds, venue_qty=venue_qty)
    faulted(venue, 'close', 'accepted_then_raised')
    venue.script('query_order_by_cloid', lambda *a: ConnectionError('down'))
    for _ in range(3):                                       # the whole first attempt, then two retries
        await loop.process_close_jobs()
    job = db.job(row['id'])
    assert len(close_orders(venue)) == 1 and venue.szi(wallet(7), 'ADA') == venue_qty - 100.0
    assert not db.positions[row['id']]['close_fill_qty'] and job['pending_cloid'] and job['pending_qty'] == 100
    assert (job['status'], job['attempts']) == ('pending', 0)
    assert sl in [o['oid'] for o in venue.orders(wallet(7))]
    assert [t for t, _, _ in notes if 'UNRESOLVED' in t] == ['CLOSE_ORDER_UNRESOLVED (HL)']
    venue._scripts.clear()
    for _ in range(3):
        await loop.process_close_jobs()
    assert len(close_orders(venue)) == 1 and venue.szi(wallet(7), 'ADA') == venue_qty - 100.0
    assert db.positions[row['id']]['close_fill_qty'] == 100.0 and job['status'] == 'done'
    assert venue.orders(wallet(7)) == []


@pytest.mark.parametrize('where', ['after_send', 'at_clear', 'at_fill'])
async def test_attack1_a_kill_around_the_send_counts_the_fill_once(where, loop, db, venue, creds, notes, clog):
    row, _, _, _ = arm(db, venue, creds, venue_qty=150.0)
    armed = [True]
    if where == 'after_send':
        def die(*args):
            if armed:
                armed.clear()
                venue._default_order(*args)
                return Kill()
            return NotImplemented
        on_leg(venue, 'close', die)
    else:
        needle = 't1c:pending_clear' if where == 'at_clear' else 't1c:fill'

        def hook(when, kind, sql):
            if armed and needle in sql and when == 'after':
                armed.clear()
                raise Kill()
        db.hook = hook
    await loop.process_close_jobs()                          # gather returns the Kill: the process "died"
    db.hook = None
    assert not armed and not db.positions[row['id']]['close_fill_qty']
    assert db.job(row['id'])['pending_cloid']
    restarted = htl.HostedTradingLoop(FakePool(db))
    for _ in range(2):
        await restarted.process_close_jobs()
    assert sum(a[3] for a in close_orders(venue)) == 100.0 and venue.szi(wallet(7), 'ADA') == 50.0
    assert db.positions[row['id']]['close_fill_qty'] == 100.0 and db.job(row['id'])['status'] == 'done'


async def test_attack1_no_commit_no_order(loop, db, venue, creds):
    row, sl, _, _ = arm(db, venue, creds)
    db.fail_next.append(('t1c:pending_set', RuntimeError('db down')))
    await loop.process_close_jobs()
    assert close_orders(venue) == [] and db.job(row['id'])['status'] == 'pending'
    await loop.process_close_jobs()
    assert len(close_orders(venue)) == 1 and db.job(row['id'])['status'] == 'done'


async def test_attack1_an_order_that_never_landed_is_cleared_then_sent_again(loop, db, venue, creds, quick_expiry,
                                                                             monkeypatch):
    row, _, _, _ = arm(db, venue, creds)
    faulted(venue, 'close', 'never_landed')
    venue.script('query_order_by_cloid', lambda *a: ConnectionError('down'))
    await loop.process_close_jobs()
    assert db.job(row['id'])['pending_cloid'] and venue.szi(wallet(7), 'ADA') == 100.0
    venue._scripts.clear()
    later = order_utils._wall() + 10_000                     # well past the order's latest possible expiry
    monkeypatch.setattr(order_utils, '_wall', lambda: later)
    await loop.process_close_jobs()                          # proven absent -> cleared -> the next rung
    assert venue.szi(wallet(7), 'ADA') == 0.0 and db.positions[row['id']]['close_fill_qty'] == 100.0
    assert db.job(row['id'])['status'] == 'done'


# ================================================================ the three new columns (main.py boot block)
def _boot_block():
    with open(os.path.join(ROOT, 'main.py'), encoding='utf-8') as f:
        tree = ast.parse(f.read())
    [node] = [n for n in ast.walk(tree) if isinstance(n, ast.For) and any(
        isinstance(c, ast.Constant) and c.value == 'pending_cloid' for c in ast.walk(n))]
    return compile(ast.Module(body=[node], type_ignores=[]), 'main.py', 'exec')


class Cursor:
    def __init__(self, have, fail=False):
        self.have, self.fail, self.ran = have, fail, []

    def execute(self, sql):
        self.ran.append(sql)
        if self.fail and sql.startswith('ALTER'):
            raise RuntimeError('lock timeout')

    def fetchall(self):
        return [(c,) for c in self.have]

    def commit(self):
        pass

    def rollback(self):
        pass


@pytest.mark.parametrize('have,added', [((), 3), (('pending_cloid',), 2),
                                        (('pending_cloid', 'pending_qty', 'entry_cloids'), 0)])
def test_the_boot_adds_only_the_missing_columns(have, added):
    cur = Cursor(have)
    exec(_boot_block(), {'cur': cur, 'conn': cur})
    assert len([s for s in cur.ran if s.startswith('ALTER')]) == added
    assert len(cur.ran) == (1 if not added else 2 + added)


def test_a_failed_column_aborts_the_boot():
    cur = Cursor((), fail=True)
    with pytest.raises(SystemExit):
        exec(_boot_block(), {'cur': cur, 'conn': cur})
    assert len([s for s in cur.ran if s.startswith('ALTER')]) == 3
