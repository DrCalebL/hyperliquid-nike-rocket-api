"""Wave 2 review fixes F1-F9 (gate_logs/fixes_w2.md). Sequences F1 A / B are the reviewer's."""
import asyncio
import threading
from datetime import timedelta
from decimal import Decimal

import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, fast_sleep, venue  # noqa: F401  (pytest fixtures)
from tests.test_master_close import clog, loop, ro_guard  # noqa: F401
from tests.test_guardian_wave2 import metered, rowed, ticks
from tests.test_position_guardian import WALLET as PASS_WALLET, _Stop, g, open_row  # noqa: F401
from tests.test_own_share_exit import (OURS, THEIRS, WALLET, add_close_job, arm, db, make, notes,  # noqa: F401
                                       sold, stops, world_of)

import follower_guard
import hl_rate
import hosted_trading_loop as htl
import position_guardian as pg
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
        release.wait(20)
        return NotImplemented
    venue.script('order', slow)
    task = asyncio.ensure_future(g._lane_tick('enforce'))
    while not sent.is_set():
        await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    release.set()
    for _ in range(800):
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


# ---------------------------------------------------------------- F5: the first look at a new entry
def just_entered(g, db, venue, monkeypatch, ack_s):
    """A signal at t=0, delivered and acknowledged at t=ack_s; our row is open and its SL is missing."""
    monkeypatch.setenv('GUARDIAN_MODE', 'enforce')
    signal = db.add_signal('sig-new', created_at=g.world.t)
    db.add_delivery(7, signal['id'], g.world.t + timedelta(seconds=ack_s))
    tp = venue.add_order(PASS_WALLET, 'ADA', 'A', 4000, 0.55, 'Take Profit Limit')
    open_row(g, db, sl_order_id=None, tp_order_id=str(tp))
    venue.set_position(PASS_WALLET, 'ADA', 4000.0, 0.5)


async def until(g, seconds, stop_extra=None):
    """The pass loop for `seconds` of World time."""
    t0 = g.world.mono

    def stop():
        if g.world.mono - t0 >= seconds:
            raise _Stop()
    g.world.on_sleep.append(stop)
    with pytest.raises(_Stop):
        await g._pass_loop()


def sl_times(g, venue):
    t0, placed = g.world.mono, []
    venue.script('order', lambda *a: placed.append(g.world.mono - t0) or NotImplemented)
    return placed


async def test_a_user_inside_the_acknowledgment_window_is_checked_when_it_ends(g, db, venue, monkeypatch):
    just_entered(g, db, venue, monkeypatch, 8)
    placed = sl_times(g, venue)
    await until(g, 320)
    assert placed and 188.0 <= placed[0] <= 191.0


async def test_a_second_yield_waits_for_the_normal_tick(g, db, venue, monkeypatch):
    just_entered(g, db, venue, monkeypatch, 8)
    placed = sl_times(g, venue)
    t0 = g.world.mono

    def another():
        if g.world.mono - t0 >= 180 and len(db.deliveries) == 1:        # acknowledged while the follow-up waits
            db.add_delivery(7, db.add_signal('sig-2', created_at=g.world.t - timedelta(hours=1))['id'], g.world.t)
    g.world.on_sleep.append(another)
    checks = []
    real = g._pass_user

    async def counted(*a):
        checks.append(round(g.world.mono - t0))
        return await real(*a)
    monkeypatch.setattr(g, '_pass_user', counted)
    await until(g, 450)
    assert checks[:3] == [180, 189, 300] and placed and placed[0] >= 360                  # not before the second window ends


@pytest.mark.parametrize('later', [1, 60])          # 60: still in its thread, no time makes it absent
async def test_a_lane_tick_cut_off_during_the_send_never_doubles_the_blind_stop(later, make, db, venue):
    g, world = blind_row(make, db, venue)
    sent, release = threading.Event(), threading.Event()

    def slow(*a):
        sent.set()
        release.wait(20)
        return NotImplemented
    venue.script('order', slow, times=1)
    task = asyncio.ensure_future(g._lane_tick('enforce'))
    while not sent.is_set():
        await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    world.advance(later)
    await g._lane_tick('enforce')
    assert len(sl_orders_sent(venue)) == 1
    release.set()                                    # it lands now (after 60 s HL refuses it as expired)
    for _ in range(800):
        if not g._sending:
            break
        await asyncio.sleep(0.01)
    assert not g._sending and stops(venue) == ([OURS] if later == 1 else [])
    await g._lane_tick('enforce')
    assert stops(venue) == [OURS] and len(sl_orders_sent(venue)) == (1 if later == 1 else 2)


async def test_a_send_that_raises_clears_its_mark_and_a_stop_is_placed_after_the_proof(make, db, venue,
                                                                                       monkeypatch):
    g, world = blind_row(make, db, venue)
    real = htl.hl_orders.submit

    def broken(*a, **k):
        monkeypatch.setattr(htl.hl_orders, 'submit', real)
        raise RuntimeError('boom')
    monkeypatch.setattr(htl.hl_orders, 'submit', broken)
    await g._lane_tick('enforce')
    assert not g._sending
    world.advance(1)
    await g._lane_tick('enforce')
    assert stops(venue) == []                        # it could still land for 15 s
    world.advance(30)
    await g._lane_tick('enforce')
    assert stops(venue) == [OURS]


# ---------------------------------------------------------------- F6: capacity
# (open-row users, other users): the worst seconds between two reads of one open-row user
WORST = {(25, 0): 121, (25, 300): 245,
         (26, 0): 182, (26, 100): 182, (26, 300): 182,
         (40, 0): 245, (40, 100): 245, (40, 300): 245,
         (60, 0): 305, (60, 100): 365, (60, 300): 365}


@pytest.mark.parametrize('n,others', sorted(WORST))
async def test_capacity_at_150ms_a_call(n, others, g, db, venue, creds, monkeypatch):
    monkeypatch.setenv('GUARDIAN_MODE', 'enforce')
    wallets = rowed(g, db, venue, creds, n)
    for uid in range(1000, 1000 + others):
        db.add_user(uid, encrypt=creds)
    metered(g, monkeypatch)
    await g._ensure_info(lane=True)
    g.world.advance(60)
    real = g._call

    async def slow(fn, *a, **k):
        out = await real(fn, *a, **k)
        g.world.advance(0.15)
        return out
    g._call = slow
    screened = set()
    venue.script('user_state', lambda wallet: screened.add(wallet) or NotImplemented)
    reads = await ticks(g, venue, 16)
    gaps = []
    for wallet in wallets:
        at = [t for t, w in reads if w == wallet]
        assert len(at) > 1, wallet
        gaps += [b - a for a, b in zip(at, at[1:])]
    missed = [u for u in range(1000, 1000 + others) if '0x%040x' % u not in screened]
    print('CAPACITY n=%d others=%d worst=%.0f missed=%d' % (n, others, max(gaps), len(missed)))
    assert not missed and max(gaps) <= WORST[n, others]


# ---------------------------------------------------------------- F4: another coin's unreadable size
def with_garbled(venue, coin, szi):
    """Every user_state answer carries one more entry."""
    real = venue._default_user_state

    def fn(address):
        out = real(address)
        out['assetPositions'].append({'position': {'coin': coin, 'szi': szi}})
        return out
    venue.script('user_state', fn)


@pytest.mark.parametrize('szi', ['n/a', None, 'nan'])
def test_only_the_coin_asked_about_must_be_readable(szi):
    state = {'assetPositions': [{'position': {'coin': 'BNB', 'szi': szi}},
                                {'position': {'coin': 'ADA', 'szi': '5'}}]}
    assert htl.coin_szi(state, 'ADA') == 5.0 and htl.coin_szi(state, 'SOL') == 0.0
    with pytest.raises(ValueError):
        htl.coin_szi(state, 'BNB')
    with pytest.raises(ValueError):
        htl.live_positions(state)                    # entries stay strict
    with pytest.raises(ValueError):
        htl.coin_szi({'assetPositions': [{'position': {'szi': szi}}]}, 'ADA')       # no coin: whose is it?


@pytest.mark.parametrize('rowed_', [True, False])
async def test_an_unreadable_entry_on_another_coin_never_stops_this_coins_repair(rowed_, g, db, venue):
    if rowed_:
        open_row(g, db, sl_order_id=None, tp_order_id=None)
    venue.set_position(PASS_WALLET, 'ADA', 4000.0, 0.5)
    with_garbled(venue, 'BNB', 'n/a')
    await g._pass(False, 0, g._clock() + 240)
    assert [a[1] for a in venue.order_calls()] == (['ADA', 'ADA'] if rowed_ else [])
    [alarm] = db.errors('GUARDIAN_READ_UNKNOWN')
    assert alarm['context']['coin'] == 'BNB'
    if not rowed_:
        assert db.errors('GUARDIAN_UNTRACKED_NAKED_POSITION')


# ---------------------------------------------------------------- F7, F8
async def test_a_tp_skipped_because_the_position_cannot_be_reread_is_alarmed(g, db, venue):
    open_row(g, db, sl_order_id=None, tp_order_id=None)
    venue.set_position(PASS_WALLET, 'ADA', 4000.0, 0.5)
    seen = []
    venue.script('user_state', lambda a: seen.append(1) or (ConnectionError('x') if len(seen) > 1
                                                            else NotImplemented))
    await g._pass(False, 0, g._clock() + 240)
    [alarm] = db.errors('GUARDIAN_TP_SKIPPED_UNREADABLE')
    assert alarm['context']['severity'] == 'warning'


async def test_a_delivery_acknowledged_just_before_the_sale_stops_it(g, db, venue, monkeypatch):
    open_row(g, db, sl_order_id=None, tp_order_id=None)
    venue.set_position(PASS_WALLET, 'ADA', 4000.0, 0.5)
    venue.mids['ADA'] = venue.marks['ADA'] = 0.40
    real = g._exchange

    async def late_delivery(*a, **k):                    # after the last busy check, before the sale
        ex = await real(*a, **k)
        db.add_delivery(7, db.add_signal('sig-late', created_at=g.world.t - timedelta(hours=1))['id'], g.world.t)
        return ex
    monkeypatch.setattr(g, '_exchange', late_delivery)
    await g._pass(False, 0, g._clock() + 240)
    assert venue.order_calls() == [] and venue.szi(PASS_WALLET, 'ADA') == 4000.0


# ---------------------------------------------------------------- F4: a size that stays unreadable is not quiet
def bnb_unreadable(venue):
    """Every user_state answer carries a BNB entry whose size is bad[0]."""
    bad = ['n/a']
    real = venue._default_user_state

    def fn(address):
        out = real(address)
        out['assetPositions'].append({'position': {'coin': 'BNB', 'szi': bad[0]}})
        return out
    venue.script('user_state', fn)
    return bad


def bnb_row(g, db, status):
    return open_row(g, db, hl_coin='BNB', symbol='BNB/USDT', status=status, sl_order_id=None, tp_order_id=None)


@pytest.mark.parametrize('status', ['open', 'needs_recovery'])     # the pass / the lane
async def test_a_coin_unreadable_round_after_round_raises_blind_for_that_coin(status, g, db, venue):
    bnb_row(g, db, status)
    if status == 'open':
        open_row(g, db, sl_order_id=None, tp_order_id=None)
        venue.set_position(PASS_WALLET, 'ADA', 4000.0, 0.5)
    bad = bnb_unreadable(venue)

    async def rounds(n):
        for _ in range(n):
            hl_rate._events.clear()
            await (g._pass(False, 0, g._clock() + 240) if status == 'open' else g._recovery_lane('off'))
            g.world.advance(120)

    await rounds(pg.BLIND_AFTER - 1)
    bad[0] = '0'                                     # one good read
    await rounds(1)
    bad[0] = 'n/a'
    await rounds(pg.BLIND_AFTER - 1)
    assert not db.errors('GUARDIAN_BLIND')
    await rounds(1)
    [alarm] = db.errors('GUARDIAN_BLIND')
    assert alarm['context']['coin'] == 'BNB' and alarm['context']['severity'] == 'critical'
    if status == 'open':
        assert [a[1] for a in venue.order_calls()] == ['ADA', 'ADA']            # the other coin is repaired


async def test_the_unreadable_count_goes_when_the_row_goes(g, db, venue):
    row = bnb_row(g, db, 'open')
    bnb_unreadable(venue)
    await g._pass(False, 0, g._clock() + 240)
    assert g._coin_unread == {(7, 'BNB'): 1}
    db.positions[row['id']]['status'] = 'closed'
    db.users[7]['agent_active'] = False                 # the user is no longer visited at all
    await g._pass(False, 0, g._clock() + 240)
    assert g._coin_unread == {}
