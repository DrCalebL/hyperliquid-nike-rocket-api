"""Wave 2 review fixes F1-F9 (gate_logs/fixes_w2.md). Sequences F1 A / B are the reviewer's."""
import asyncio
import threading
from datetime import timedelta
from decimal import Decimal

import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, fast_sleep, venue  # noqa: F401  (pytest fixtures)
from tests.test_master_close import clog, loop, ro_guard  # noqa: F401
from tests.test_own_share_exit import (OURS, THEIRS, WALLET, add_close_job, arm, db, make, notes,  # noqa: F401
                                       sold, stops, world_of)

import follower_guard
import hl_rate
import hosted_trading_loop as htl
import order_utils


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    follower_guard._inflight.clear()
    htl.unproven_sales.clear()
    monkeypatch.setattr(order_utils, '_thread_sleep', lambda s: None)
    yield
    follower_guard._inflight.clear()


def my_sells(venue, since=0):
    return [a[3] for a in venue.order_calls()[since:] if 'limit' in a[5]]


def frozen_fills(venue):
    """HL lists nothing newer than what it lists now."""
    old = [dict(f) for f in venue.acct(WALLET)['fills']]
    venue.script('user_fills_by_time', lambda *a: old)


def about_to_close(db, venue, status='open'):
    """1000 of ours + 500 of theirs, our SL gone and the mark past it: the guardian sells our 1000."""
    row, sl, tp = arm(db, venue, status=status)
    venue.external_cancel(WALLET, sl)
    g, world = world_of(db, venue)
    venue.marks['ADA'] = venue.mids['ADA'] = 0.44
    return g, world, row


async def run_round(g, status):
    await (g._lane_tick('enforce') if status == 'needs_recovery' else g._pass(False, 0, g._clock() + 240))


# ---------------------------------------------------------------- F1: a sale is counted before the token goes
@pytest.mark.parametrize('lag', [False, True])
async def test_a_close_job_right_after_a_guardian_sale_leaves_their_units(lag, make, db, venue, loop):
    make()
    g, world, row = about_to_close(db, venue)
    frozen = lag and frozen_fills(venue)
    await run_round(g, 'open')
    assert venue.szi(WALLET, 'ADA') == THEIRS
    assert db.positions[row['id']]['close_fill_qty'] == OURS
    add_close_job(db, row)
    n = len(venue.order_calls())
    await loop.process_close_jobs()
    assert my_sells(venue, n) == [] and venue.szi(WALLET, 'ADA') == THEIRS
    assert db.job(row['id'])['status'] == 'done'


@pytest.mark.parametrize('lag', [False, True])
async def test_a_cut_off_sale_is_counted_before_the_next_tick(lag, make, db, venue):
    make()
    g, world, row = about_to_close(db, venue, 'needs_recovery')
    old = [dict(f) for f in venue.acct(WALLET)['fills']]
    sent, release = threading.Event(), threading.Event()

    def slow(*a):
        sent.set()
        release.wait(5)
        return NotImplemented
    venue.script('order', slow)
    task = asyncio.ensure_future(g._lane_tick('enforce'))
    while not sent.is_set():
        await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    release.set()
    for _ in range(300):
        if not follower_guard.is_inflight(7):
            break
        await asyncio.sleep(0.01)
    if lag:
        venue.script('user_fills_by_time', lambda *a: old)
    n = len(venue.order_calls())
    world.advance(1)
    await g._lane_tick('enforce')
    assert my_sells(venue, n) == [] and venue.szi(WALLET, 'ADA') == THEIRS


@pytest.mark.parametrize('hinted', [False, True])
async def test_a_guardian_sale_is_not_labelled_as_a_time_exit_and_is_billed_once(hinted, make, db, venue):
    monitor = make()
    g, world, row = about_to_close(db, venue)
    if hinted:                                     # an earlier CLOSE attempt wrote its hint and sold nothing
        db.positions[row['id']]['exit_hint'] = 'TIME'
    await run_round(g, 'open')
    from tests.test_own_share_exit import check
    await check(monitor, db, row)
    await check(monitor, db, row)
    [trade] = db.trades
    assert trade['exit_type'] == 'SL' and trade['position_size'] == OURS


async def test_the_jobs_rung_guard_refuses_a_plan_older_than_the_guardians_sale(make, db, venue):
    make()
    g, world, row = about_to_close(db, venue)
    add_close_job(db, row)
    db.job(row['id'])['status'] = 'failed'
    await run_round(g, 'open')
    db.job(row['id'])['status'] = 'pending'
    meter = htl._FillMeter(None, g.db_pool, row['id'], planned=None)           # read before the sale
    assert not await meter.before_send('0x1', 10.0)


def unproven(venue):
    venue.fault('accepted_then_raised')
    venue.script('query_order_by_cloid', lambda *a: ConnectionError('down'))


@pytest.mark.parametrize('extra', [THEIRS, 0])                   # their units beside ours / the plain ladder
async def test_an_unproven_rung_holds_the_row_for_guardian_and_close_job(extra, make, db, venue, loop,
                                                                         monkeypatch):
    make()
    row, sl, tp = arm(db, venue, extra=extra)
    venue.external_cancel(WALLET, sl)
    g, world = world_of(db, venue)
    monkeypatch.setattr(htl, '_mono', lambda: world.mono)
    venue.marks['ADA'] = venue.mids['ADA'] = 0.44
    frozen_fills(venue)
    venue.fault('never_landed')
    venue.script('query_order_by_cloid', lambda *a: ConnectionError('down'))
    await run_round(g, 'open')
    n = len(venue.order_calls())
    world.advance(30)
    await run_round(g, 'open')
    assert my_sells(venue, n) == [] and db.errors('GUARDIAN_SALE_UNPROVEN')
    add_close_job(db, row)
    await loop.process_close_jobs()
    assert my_sells(venue, n) == [] and db.job(row['id'])['status'] == 'pending'
    world.advance(htl.SALE_HOLD_S)
    await loop.process_close_jobs()
    assert my_sells(venue, n) != []                                            # nothing landed: the job sells now


async def test_a_failed_write_of_the_sale_holds_the_row_and_is_retried(make, db, venue, loop, monkeypatch):
    make()
    g, world, row = about_to_close(db, venue)
    monkeypatch.setattr(htl, '_mono', lambda: world.mono)
    frozen_fills(venue)
    db.fail_next += [('hlg:row_sold', RuntimeError('database down'))]
    await run_round(g, 'open')
    assert not db.positions[row['id']]['close_fill_qty'] and db.errors('GUARDIAN_SALE_NOT_COUNTED')
    n = len(venue.order_calls())
    world.advance(htl.SALE_HOLD_S + 1)                              # held past the expiry while unwritten
    add_close_job(db, row)
    await loop.process_close_jobs()
    assert my_sells(venue, n) == [] and db.job(row['id'])['status'] == 'pending'
    await g._lane_tick('enforce')
    assert db.positions[row['id']]['close_fill_qty'] == OURS
    await g._lane_tick('enforce')                                   # written once, whatever is retried
    await loop.process_close_jobs()
    assert db.positions[row['id']]['close_fill_qty'] == OURS
    assert my_sells(venue, n) == [] and venue.szi(WALLET, 'ADA') == THEIRS


@pytest.mark.parametrize('extra', [THEIRS, 0])
async def test_only_what_was_proven_sold_is_counted(extra, make, db, venue):
    """Their units beside ours / the plain ladder; the IOCs fill 300 each, so three rungs sell 900 of 1000."""
    make()
    row, sl, tp = arm(db, venue, extra=extra)
    venue.external_cancel(WALLET, sl)
    g, world = world_of(db, venue)
    venue.marks['ADA'] = venue.mids['ADA'] = 0.44
    venue.ioc_fill_cap = 300.0
    await run_round(g, 'open')
    assert db.positions[row['id']]['close_fill_qty'] == 900.0 and venue.szi(WALLET, 'ADA') == extra + 100.0


# ---------------------------------------------------------------- F2: a stop we resize is not churn
@pytest.mark.parametrize('times', [4, 6])
async def test_our_tp_part_filling_again_and_again_never_ends_in_a_market_close(times, make, db, venue):
    make()
    row, sl, tp = arm(db, venue)
    g, world = world_of(db, venue)
    venue.marks['ADA'] = venue.mids['ADA'] = 0.549
    for i in range(1, times + 1):
        order = next(o for o in venue.orders(WALLET) if str(o['oid']) == db.positions[row['id']]['tp_order_id'])
        sold(venue, order['oid'], 100.0, 0.55, cloid=order['cloid'])
        hl_rate._events.clear()                         # the meter runs on real time, the World does not
        await g._pass(False, 0, g._clock() + 240)
        assert stops(venue) == [OURS - 100 * i], (i, [(e["error_type"], e["context"]) for e in db.error_logs][-6:])
        world.advance(120)
    assert my_sells(venue) == [] and venue.szi(WALLET, 'ADA') == OURS + THEIRS - 100 * times
    assert not db.errors('GUARDIAN_CHURN')


async def test_our_stop_deleted_three_times_still_ends_in_a_close(make, db, venue):
    make()
    row, sl, tp = arm(db, venue)
    g, world = world_of(db, venue)
    for _ in range(4):
        for o in [o for o in venue.orders(WALLET) if o['orderType'] == 'Stop Market']:
            venue.external_cancel(WALLET, o['oid'])
        hl_rate._events.clear()                         # the meter runs on real time, the World does not
        await g._pass(False, 0, g._clock() + 240)
        world.advance(120)
    assert my_sells(venue) == [OURS] and db.errors('GUARDIAN_CHURN')


# ---------------------------------------------------------------- F3: rounds are not always LANE_S apart
def blind_row(make, db, venue):
    make()
    row, sl, tp = arm(db, venue, status='needs_recovery')
    venue.external_cancel(WALLET, sl)
    db.positions[row['id']]['sl_order_id'] = None
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))
    return world_of(db, venue)


def sl_orders_sent(venue):
    return [a for a in venue.order_calls() if 'trigger' in a[5] and a[5]['trigger']['tpsl'] == 'sl']


async def test_a_timed_out_blind_stop_that_lands_late_is_not_doubled_by_a_quick_next_tick(make, db, venue):
    g, world = blind_row(make, db, venue)
    venue.fault('landed_late')
    await g._lane_tick('enforce')
    world.advance(1)
    await g._lane_tick('enforce')
    venue.land_late()
    assert len(sl_orders_sent(venue)) == 1 and stops(venue) == [OURS]


async def test_a_cloid_this_process_did_not_send_is_absent_only_after_start_plus_20s(make, db, venue):
    g, world = blind_row(make, db, venue)
    g._started = world.epoch()                       # a restart: the old process may have sent just before it
    await g._lane_tick('enforce')
    assert sl_orders_sent(venue) == []
    world.advance(26)
    await g._lane_tick('enforce')
    assert len(sl_orders_sent(venue)) == 1


async def test_run_notes_when_the_process_started(make, db, venue, monkeypatch):
    g, world = blind_row(make, db, venue)

    async def nothing():
        pass
    monkeypatch.setattr(g, '_lane_loop', nothing)
    monkeypatch.setattr(g, '_pass_loop', nothing)
    began = world.epoch()
    await g.run()
    assert g._started == began
