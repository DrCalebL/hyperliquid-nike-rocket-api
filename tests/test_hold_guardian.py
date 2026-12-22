"""
position_guardian for wave 3: T4 (a stop send that hangs is alarmed) and T8 (the guardian by kind: a BNB hold has a
stop and no take profit, is sold by price only on a fresh mark past it, and each coin is busy on its own).
"""
import asyncio
import threading
from datetime import timedelta

import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (fixtures)
from tests.fakes.fake_pool import FakePool
from tests.test_guardian_wave2 import metered
from tests.test_position_guardian import WALLET, bracket, open_row, run_pass

from tests.fakes.fake_hold import HoldDB, add_bnb

import hl_orders
import hl_rate
import position_guardian as pg


@pytest.fixture
def db():
    return HoldDB()


@pytest.fixture
def g(venue, db, creds, notes, fast_sleep):
    guardian = pg.HLPositionGuardian(FakePool(db))
    guardian.world = fake_hl.World(guardian, db, venue)
    db.add_user(7, encrypt=creds)
    hl_rate._events.clear()                  # the meter runs on real time: a full one would spin a patched sleep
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


# ================================================================ T8: the guardian by kind (BNB hold)
MODES3 = ('off', 'shadow', 'enforce')


@pytest.fixture
def bnb(venue):
    add_bnb(venue, 600.0)


def hold_row(g, db, venue, live=2.0, **kw):
    """A BNB hold of 2 with its stop level 570 and the position live on the venue; no order rests yet."""
    sig = db.add_signal('sig-hold', strategy='hold')
    sig['master_trade_id'] = 'm' * 32
    venue.set_position(WALLET, 'BNB', live, 600.0)
    fields = dict(user_id=7, signal_id=sig['id'], kind='hold', symbol='BNB/USDT', hl_coin='BNB', side='BUY',
                  quantity=2.0, target_sl=570.0, target_tp=None, sl_order_id=None, tp_order_id=None,
                  entry_order_id='700', entry_fill_price=600.0, status='open', close_fill_qty=None,
                  opened_at=g.world.t - timedelta(minutes=10))
    fields.update(kw)
    row = db.add_position(**fields)
    if fields['entry_order_id'] == '700':
        venue.add_fill(WALLET, 'BNB', 'B', 2.0, 600.0, 'Open Long', int((g.world.epoch() - 600) * 1000), 700)
    return row


def stop(venue, level=570.0, qty=2.0, row=None, seq=1):
    """A resting BNB stop; with `row`, one of ours by client order id."""
    oid = venue.add_order(WALLET, 'BNB', 'A', qty, level, 'Stop Market')
    if row is not None:
        venue.orders(WALLET, 'BNB')[-1]['cloid'] = hl_orders.make_cloid(hl_orders.Leg.SL, row['id'], seq)
    return oid


def recorded_stop(g, db, venue, row, **kw):
    oid = stop(venue, **kw)
    db.positions[row['id']]['sl_order_id'] = str(oid)
    return oid


def sells(venue):
    return [a for a in venue.order_calls() if 'limit' in a[5]]


def stops_sent(venue):
    return [a for a in venue.order_calls() if 'trigger' in a[5]]


def bnb_stops(venue):
    return [o for o in venue.orders(WALLET, 'BNB') if o['orderType'] == 'Stop Market']


def assert_one_correct_stop(venue):
    [o] = bnb_stops(venue)
    assert (float(o['triggerPx']), float(o['sz'])) == (570.0, 2.0)
    assert all(a[5]['trigger']['tpsl'] == 'sl' for a in stops_sent(venue)) and not sells(venue)


async def lane(g, mode, seconds=pg.LANE_S):
    await g._recovery_lane(mode)
    g.world.advance(seconds)


def fail_stops(venue, times=None):
    venue.script('order', lambda a, c, b, sz, px, ot, ro: fake_hl.err_status('rejected') if 'trigger' in ot
                 else NotImplemented, times=times)


@pytest.mark.parametrize('mode', MODES3)
async def test_a_recovery_hold_with_an_unrecorded_stop_of_ours_is_restored_not_sold(g, db, venue, bnb, mode):
    row = hold_row(g, db, venue, status='needs_recovery')
    oid = stop(venue, row=row)
    await lane(g, mode)
    got = db.positions[row['id']]
    assert (got['status'], got['sl_order_id']) == ('open', str(oid))
    assert venue.order_calls() == [] and not db.errors('GUARDIAN_TP_MISSING')


@pytest.mark.parametrize('mode', ['off', 'shadow'])
async def test_a_recovery_hold_with_its_recorded_stop_is_restored(g, db, venue, bnb, mode):
    row = hold_row(g, db, venue, status='needs_recovery')
    recorded_stop(g, db, venue, row)
    await lane(g, mode)
    assert db.positions[row['id']]['status'] == 'open' and venue.order_calls() == []


async def test_a_naked_recovery_hold_is_given_its_stop_in_enforce(g, db, venue, bnb):
    row = hold_row(g, db, venue, status='needs_recovery')
    await lane(g, 'enforce')
    assert_one_correct_stop(venue)
    await lane(g, 'enforce')
    assert db.positions[row['id']]['status'] == 'open' and len(venue.order_calls()) == 1


@pytest.mark.parametrize('mode', ['off', 'shadow'])
async def test_a_naked_recovery_hold_is_closed_outside_enforce(g, db, venue, bnb, mode):
    hold_row(g, db, venue, status='needs_recovery')
    await lane(g, mode)
    assert len(sells(venue)) == 1 and venue.szi(WALLET, 'BNB') == 0


@pytest.mark.parametrize('broken', ['deleted', 'short', 'moved', 'duplicate'])
async def test_an_open_holds_stop_is_repaired_without_a_take_profit(g, db, venue, bnb, broken):
    row = hold_row(g, db, venue)
    if broken == 'deleted':
        db.positions[row['id']]['sl_order_id'] = '999'
    elif broken == 'short':
        recorded_stop(g, db, venue, row, qty=1.0)
    elif broken == 'moved':
        recorded_stop(g, db, venue, row, level=550.0)
    else:
        recorded_stop(g, db, venue, row)
        stop(venue, row=row, seq=2)
    await run_pass(g)
    assert_one_correct_stop(venue)
    assert db.positions[row['id']]['sl_order_id'] == str(bnb_stops(venue)[0]['oid'])
    assert not [e for e in db.error_logs if 'TP_' in e['error_type']]


async def test_a_hold_stop_deleted_five_times_is_placed_each_time_and_never_sold(g, db, venue, bnb):
    row = hold_row(g, db, venue)
    for i in range(5):
        for o in bnb_stops(venue):
            venue.external_cancel(WALLET, o['oid'])
        await run_pass(g)
        assert_one_correct_stop(venue)
        g.world.advance(120)
        hl_rate._events.clear()
    assert len(stops_sent(venue)) == 5 and db.errors('GUARDIAN_CHURN') and venue.szi(WALLET, 'BNB') == 2.0
    assert db.positions[row['id']]['status'] == 'open'


async def test_a_rejected_stop_on_an_open_hold_is_alarmed_never_sold(g, db, venue, bnb, notes):
    hold_row(g, db, venue)
    fail_stops(venue, times=3)
    await run_pass(g)
    assert db.errors('GUARDIAN_HOLD_SL_REPLACE_FAILED') and not sells(venue) and venue.szi(WALLET, 'BNB') == 2.0
    assert any('HOLD_SL_REPLACE_FAILED' in t for t, _, _ in notes)
    g.world.advance(120)
    await run_pass(g)                                   # accepted now
    assert len(bnb_stops(venue)) == 1 and not sells(venue)


async def test_a_rejected_stop_on_a_recovery_hold_still_closes(g, db, venue, bnb):
    hold_row(g, db, venue, status='needs_recovery')
    fail_stops(venue)
    await lane(g, 'enforce')
    assert len(sells(venue)) == 1 and venue.szi(WALLET, 'BNB') == 0


def _first_mark_low(venue, then=None):
    """The tick's cached mark is past the stop; the read right before a sale is the default (600) or `then`."""
    n = [0]

    def meta(*a):
        n[0] += 1
        if n[0] == 1:
            venue.marks['BNB'] = 560.0
            out = venue._default_meta_and_asset_ctxs()
            venue.marks['BNB'] = 600.0
            return out
        return NotImplemented if then is None else then
    venue.script('meta_and_asset_ctxs', meta)


async def test_a_hold_is_not_sold_on_a_cached_mark_the_fresh_one_denies(g, db, venue, bnb):
    hold_row(g, db, venue)
    _first_mark_low(venue)
    await run_pass(g)
    assert_one_correct_stop(venue)
    assert venue.szi(WALLET, 'BNB') == 2.0


async def test_a_hold_past_its_stop_on_a_fresh_mark_is_sold_reduce_only(g, db, venue, bnb):
    hold_row(g, db, venue)
    venue.marks['BNB'] = venue.mids['BNB'] = 560.0
    await run_pass(g)
    [sale] = sells(venue)
    assert sale[6] and venue.szi(WALLET, 'BNB') == 0 and db.errors('GUARDIAN_CLOSE')


async def test_a_hold_is_not_sold_when_the_fresh_mark_is_unreadable(g, db, venue, bnb):
    hold_row(g, db, venue)
    _first_mark_low(venue, then=RuntimeError('down'))
    await run_pass(g)
    assert not sells(venue) and len(stops_sent(venue)) == 1 and venue.szi(WALLET, 'BNB') == 2.0


async def test_a_waiting_close_job_and_a_stale_mark_still_leave_the_hold_its_stop(g, db, venue, bnb):
    row = hold_row(g, db, venue)
    db.add_master_close('m' * 32, symbol='BNB/USDT')
    db.add_job(row['id'], 7, 'm' * 32).update(last_error='waiting')
    _first_mark_low(venue)
    await run_pass(g)
    assert_one_correct_stop(venue)


def _fills_down(venue):
    venue.script('user_fills_by_time', lambda *a: RuntimeError('down'))


async def test_unreadable_fills_with_the_stop_in_full_read_and_send_nothing(g, db, venue, bnb):
    row = hold_row(g, db, venue)
    recorded_stop(g, db, venue, row)
    _fills_down(venue)
    await run_pass(g)
    assert 'user_fills_by_time' not in venue.names('info') and venue.order_calls() == []


async def test_unreadable_fills_without_a_stop_place_one_blind_stop_then_adopt_it(g, db, venue, bnb):
    row = hold_row(g, db, venue)
    _fills_down(venue)
    for _ in range(3):
        await run_pass(g)
        g.world.advance(700)
        hl_rate._events.clear()
    assert_one_correct_stop(venue)
    assert len(venue.order_calls()) == 1 and db.positions[row['id']]['sl_order_id'] is None
    venue._scripts.pop('user_fills_by_time')
    await run_pass(g)
    assert db.positions[row['id']]['sl_order_id'] == str(bnb_stops(venue)[0]['oid'])
    assert len(venue.order_calls()) == 1


async def test_an_unrecorded_stop_of_ours_is_saved_on_an_open_hold(g, db, venue, bnb):
    """A timed-out send that landed: the stop rests, its id is not on the row."""
    row = hold_row(g, db, venue)
    oid = stop(venue, row=row)
    await run_pass(g)
    assert db.positions[row['id']]['sl_order_id'] == str(oid) and venue.order_calls() == []


async def test_a_stale_recorded_id_is_replaced_by_the_unrecorded_stop_of_ours(g, db, venue, bnb):
    row = hold_row(g, db, venue, sl_order_id='999')
    oid = stop(venue, row=row)
    await run_pass(g)
    assert db.positions[row['id']]['sl_order_id'] == str(oid) and venue.order_calls() == []


async def test_a_customers_stop_at_our_level_is_never_adopted(g, db, venue, bnb):
    row = hold_row(g, db, venue)
    stop(venue)
    await run_pass(g)
    assert db.positions[row['id']]['sl_order_id'] is None and venue.order_calls() == []
    assert 'cancel' not in venue.names()


async def test_shadow_adopts_nothing(g, db, venue, bnb):
    row = hold_row(g, db, venue)
    stop(venue, row=row)
    await run_pass(g, dry=True)
    assert db.positions[row['id']]['sl_order_id'] is None


@pytest.mark.parametrize('kind,entered', [('hold', False), ('t1', None)])
async def test_a_hold_that_never_entered_is_marked_so(g, db, venue, bnb, kind, entered):
    row = hold_row(g, db, venue, live=0, status='needs_recovery', entry_order_id='pending-entry', entry_cloids=True,
                   entry_fill_price=None, kind=kind, target_tp=None if kind == 'hold' else 650.0)
    for _ in range(3):
        await lane(g, 'enforce', 130)
    got = db.positions[row['id']]
    assert (got['status'], got['entry_order_id']) == ('closed_manual',
                                                      'not-entered' if entered is False else 'pending-entry')


async def test_a_hold_with_an_entry_order_in_doubt_stays_blocking(g, db, venue, bnb):
    row = hold_row(g, db, venue, live=0, status='needs_recovery', entry_order_id='pending-entry', entry_cloids=True,
                   entry_fill_price=None)
    second = hl_orders.make_cloid(hl_orders.Leg.ENTRY, row['id'], 2)
    venue.script('query_order_by_cloid', lambda user, cloid: {'junk': 1} if str(getattr(cloid, 'to_raw',
                 lambda: cloid)()) == second else NotImplemented)
    for _ in range(3):
        await lane(g, 'enforce', 130)
    assert db.positions[row['id']]['entry_order_id'] == 'pending-entry'


def _two_coins(g, db, venue, uid=7, wallet=WALLET):
    ada = db.add_position(user_id=uid, status='open', side='BUY', quantity=4000.0, target_sl=0.45, target_tp=0.55,
                          entry_order_id='900', opened_at=g.world.t - timedelta(minutes=10), signal_id=None)
    tp = venue.add_order(wallet, 'ADA', 'A', 4000, 0.55, 'Take Profit Limit')
    sl = venue.add_order(wallet, 'ADA', 'A', 4000, 0.45, 'Stop Market')
    venue.set_position(wallet, 'ADA', 4000.0, 0.5)
    ada.update(sl_order_id=str(sl), tp_order_id=str(tp))
    return ada, sl


@pytest.mark.parametrize('broken', ['ADA', 'BNB'])
async def test_one_broken_coin_is_repaired_alone(g, db, venue, bnb, broken):
    ada, ada_sl = _two_coins(g, db, venue)
    row = hold_row(g, db, venue)
    bnb_sl = recorded_stop(g, db, venue, row)
    venue.external_cancel(WALLET, ada_sl if broken == 'ADA' else bnb_sl)
    await run_pass(g)
    [sent] = venue.order_calls()
    assert sent[1] == broken and sent[5]['trigger']['tpsl'] == 'sl' and 'cancel' not in venue.names()


async def test_a_bnb_close_in_flight_does_not_block_the_ada_stop(g, db, venue, bnb):
    ada, ada_sl = _two_coins(g, db, venue)
    row = hold_row(g, db, venue)
    venue.external_cancel(WALLET, ada_sl)
    db.add_master_close('m' * 32, symbol='BNB/USDT')
    db.add_job(row['id'], 7, 'm' * 32)['pending_cloid'] = '0x1'
    await run_pass(g)
    [sent] = venue.order_calls()
    assert sent[1] == 'ADA' and db.errors('GUARDIAN_YIELD_INFLIGHT')
    assert not bnb_stops(venue)                          # BNB itself is left to its CLOSE job


async def test_a_bnb_close_in_flight_does_not_block_the_ada_recovery(g, db, venue, bnb):
    ada, ada_sl = _two_coins(g, db, venue)
    venue.external_cancel(WALLET, ada_sl)
    ada['status'] = 'needs_recovery'
    row = hold_row(g, db, venue, status='needs_recovery')
    db.add_master_close('m' * 32, symbol='BNB/USDT')
    db.add_job(row['id'], 7, 'm' * 32)['pending_cloid'] = '0x1'
    await lane(g, 'enforce')
    assert [a[1] for a in venue.order_calls()] == ['ADA']


async def test_25_users_with_two_rows_fit_one_tick(g, db, venue, bnb, creds, monkeypatch):
    del db.users[7]                                  # only open-row users: nobody else takes a share of the tick
    for uid in range(100, 125):
        db.add_user(uid, encrypt=creds)
        wallet = db.users[uid]['hl_wallet_address']
        _two_coins(g, db, venue, uid, wallet)
        sig = db.add_signal('s%d' % uid, strategy='hold')
        venue.set_position(wallet, 'BNB', 2.0, 600.0)
        sl = venue.add_order(wallet, 'BNB', 'A', 2.0, 570.0, 'Stop Market')
        db.add_position(user_id=uid, signal_id=sig['id'], kind='hold', symbol='BNB/USDT', hl_coin='BNB', side='BUY',
                        quantity=2.0, target_sl=570.0, target_tp=None, sl_order_id=str(sl), tp_order_id=None,
                        status='open', entry_order_id='700', opened_at=g.world.t - timedelta(minutes=10))
    metered(g, monkeypatch)
    await g._ensure_info(lane=True)
    g.world.advance(60)
    assert await run_pass(g) == 0 and not db.errors('GUARDIAN_BUDGET') and venue.order_calls() == []


async def test_a_hold_is_never_past_the_t1_max_hold(g, db, venue, bnb):
    row = hold_row(g, db, venue, opened_at=g.world.t - timedelta(hours=171))
    await g._report_past_max_hold()
    assert not db.errors('GUARDIAN_T1_ROW_PAST_MAX_HOLD')
    db.positions[row['id']]['kind'] = 't1'
    await g._report_past_max_hold()
    assert db.errors('GUARDIAN_T1_ROW_PAST_MAX_HOLD')


@pytest.mark.parametrize('mode', MODES3)
async def test_an_unenforced_hold_is_alarmed_once_an_hour(g, db, venue, bnb, mode):
    row = hold_row(g, db, venue)
    recorded_stop(g, db, venue, row)
    for _ in range(3):
        await g._lane_tick(mode)
        g.world.advance(30)
    assert len(db.errors('GUARDIAN_HOLD_ROW_NOT_ENFORCED')) == (0 if mode == 'enforce' else 1)
    g.world.advance(3600)
    await g._lane_tick(mode)
    assert len(db.errors('GUARDIAN_HOLD_ROW_NOT_ENFORCED')) == (0 if mode == 'enforce' else 2)
    assert venue.order_calls() == []


async def test_a_stop_of_ours_larger_than_our_share_is_replaced_not_adopted(g, db, venue, bnb):
    """1 of our 2 is already sold and counted; the customer holds 1 more. The full-size stop would sell theirs, and a
    recorded one would later pass for proof that nothing of ours had traded."""
    row = hold_row(g, db, venue, close_fill_qty=1.0)
    big = stop(venue, row=row)
    await run_pass(g)
    [o] = bnb_stops(venue)
    assert o['oid'] != big and float(o['sz']) == 1.0
    assert db.positions[row['id']]['sl_order_id'] == str(o['oid']) and not sells(venue)


@pytest.mark.parametrize('found,never', [
    ([('ABSENT', {}), ('KNOWN', {'status': 'canceled', 'filled_sz': 0.0})], True),
    ([('ABSENT', {}), ('UNKNOWN', {'unknown_oid': True})], False),
    ([('KNOWN', {'status': 'open', 'filled_sz': 0.0})], False),
    ([('KNOWN', {'status': 'filled', 'filled_sz': 1.0})], False),
    (None, False), ([], False)])
def test_never_entered_needs_proof_for_every_cloid(found, never):
    if found:
        found = [hl_orders.Resolution(getattr(hl_orders.State, state), **kw) for state, kw in found]
    assert pg.HLPositionGuardian._never_entered(found) is never


async def test_churn_never_turns_into_a_sale_when_the_mark_falls_after_the_plan(g, db, venue, bnb):
    hold_row(g, db, venue)
    for i in range(3):
        for o in bnb_stops(venue):
            venue.external_cancel(WALLET, o['oid'])
        await run_pass(g)
        g.world.advance(120)
        hl_rate._events.clear()
    for o in bnb_stops(venue):
        venue.external_cancel(WALLET, o['oid'])
    n = [0]

    def meta(*a):                        # the tick's mark is above the stop, any later one below it
        n[0] += 1
        if n[0] > 1:
            venue.marks['BNB'] = 560.0
        return NotImplemented
    venue.script('meta_and_asset_ctxs', meta)
    await run_pass(g)
    assert not sells(venue) and venue.szi(WALLET, 'BNB') == 2.0 and len(stops_sent(venue)) == 4


async def test_a_rejected_replacement_never_leaves_the_oversized_stop_recorded(g, db, venue, bnb):
    row = hold_row(g, db, venue, close_fill_qty=1.0)
    stop(venue, row=row)
    fail_stops(venue)
    await run_pass(g)
    assert db.positions[row['id']]['sl_order_id'] is None and not sells(venue) and len(bnb_stops(venue)) == 1


async def test_a_coin_with_a_close_in_flight_gets_no_write_at_all(g, db, venue, bnb):
    row = hold_row(g, db, venue)
    stop(venue, row=row)
    db.add_master_close('m' * 32, symbol='BNB/USDT')
    db.add_job(row['id'], 7, 'm' * 32)['pending_cloid'] = '0x1'
    await run_pass(g)
    assert db.positions[row['id']]['sl_order_id'] is None and venue.order_calls() == [] and db.errors(
        'GUARDIAN_YIELD_INFLIGHT')


async def test_a_recovery_coin_with_a_close_in_flight_gets_no_write_at_all(g, db, venue, bnb):
    row = hold_row(g, db, venue, status='needs_recovery')
    stop(venue, row=row)
    db.add_master_close('m' * 32, symbol='BNB/USDT')
    db.add_job(row['id'], 7, 'm' * 32)['pending_cloid'] = '0x1'
    await lane(g, 'enforce')
    assert db.positions[row['id']]['sl_order_id'] is None and venue.order_calls() == [] and db.errors(
        'GUARDIAN_YIELD_INFLIGHT')
