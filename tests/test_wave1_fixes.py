"""
Wave 1 review fixes (trading loop, order utils, setup): M1, M2, M4 (CLOSE jobs, entry pacing), M7 (alarm), M8, M9,
M10, S1 (CLOSE half), P1, P2, P5-P8.
"""
import itertools
import os
import time
from datetime import timedelta

import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_close import CloseDB
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_pool import FakeDB, FakePool
from tests.test_entry_kill_recovery import WALLET, _clean, make_signal, make_user, rows  # noqa: F401
from tests.test_master_close import arm, clog, close_orders, loop, ro_guard, wallet  # noqa: F401
from tests.test_post_entry_recovery import unconfirmed_entry

import hl_orders
import hl_rate
import hosted_trading_loop as htl
import order_utils

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@pytest.fixture
def db():
    return CloseDB()


@pytest.fixture
def quick_expiry(monkeypatch):
    clock = itertools.count(time.time(), 3.0)
    monkeypatch.setattr(order_utils, '_wall', lambda: next(clock))
    monkeypatch.setattr(order_utils, '_thread_sleep', lambda s: None)


@pytest.fixture
def clockm(monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(htl, '_mono', lambda: now[0])
    return now


def mailed(notes, title):
    return [n for n in notes if n[0] == title]


def lose_entry(venue, kind):
    """The entry IOC's reply is lost ('accepted_then_raised' / 'never_landed')."""
    left = [1]

    def order(a, c, b, sz, px, ot, ro):
        if 'limit' in ot and not ro and left[0]:
            left[0] -= 1
            venue.fault(kind)
        return NotImplemented
    venue.script('order', order)


def stopped(venue):
    return [o for o in venue.orders(WALLET) if o['orderType'] == 'Stop Market']


# ================================================================ M1: opened_at and the entry marker
async def test_m1_an_unknown_entry_keeps_pending_entry_and_its_opened_at(venue, db, creds, notes, fast_sleep,
                                                                         quick_expiry):
    lose_entry(venue, 'accepted_then_raised')
    venue.script('query_order_by_cloid', lambda *a: ConnectionError('down'))
    venue.script('user_state', lambda *a: ConnectionError('down') if venue.order_calls() else NotImplemented)
    db.clock = db.now()
    start = db.clock

    def later(a, c, b, sz, px, ot, ro):
        db.clock = start + timedelta(seconds=60)
        return NotImplemented
    venue.script('order', later)
    assert await htl.HostedTradingLoop(FakePool(db)).execute_trade(make_user(db, creds), make_signal(db)) is False
    [row] = rows(db)
    assert (row['status'], row['entry_order_id']) == ('needs_recovery', 'pending-entry')
    assert row['opened_at'] < start


async def test_m1_a_real_oid_is_stored_and_the_lane_may_act_at_once(venue, db, creds, notes, fast_sleep):
    db.clock = db.now()
    start = db.clock

    def later(a, c, b, sz, px, ot, ro):
        db.clock = start + timedelta(seconds=60)
        return NotImplemented
    venue.script('order', later)
    unconfirmed_entry(venue)
    assert await htl.HostedTradingLoop(FakePool(db)).execute_trade(make_user(db, creds), make_signal(db)) is False
    [row] = rows(db)
    assert (row['status'], row['entry_order_id']) == ('needs_recovery', '555')
    assert row['opened_at'] == start + timedelta(seconds=60)


# ================================================================ M2: the position is no proof while HL says no
async def test_m2_a_position_is_not_our_fill_while_the_entry_is_not_at_hl(venue, db, creds, notes, fast_sleep,
                                                                          quick_expiry):
    lose_entry(venue, 'never_landed')
    venue.script('query_order_by_cloid', lambda *a: {'status': 'unknownOid'})

    def theirs(*a):                                          # the customer's own buy, after our lost order
        if venue.order_calls():
            venue.set_position(WALLET, 'ADA', 700.0, 0.5)
        return NotImplemented
    venue.script('user_state', theirs)
    assert await htl.HostedTradingLoop(FakePool(db)).execute_trade(make_user(db, creds), make_signal(db)) is False
    assert stopped(venue) == [] and len(venue.order_calls()) == 1
    assert [r for r in rows(db) if r['status'] == 'open'] == []


# ================================================================ M7: blocked by open orders is alarmed
async def test_m7_an_entry_blocked_by_open_orders_is_alarmed_once(venue, db, creds, notes, fast_sleep):
    user, signal = make_user(db, creds), make_signal(db)
    venue.add_order(WALLET, 'ADA', 'A', 10.0, 0.4)
    loop_ = htl.HostedTradingLoop(FakePool(db))
    assert await loop_.execute_trade(user, signal) is False
    assert venue.order_calls() == []
    assert len(db.errors('ENTRY_BLOCKED_OPEN_ORDERS')) == 1
    assert len(mailed(notes, 'ENTRY_BLOCKED_OPEN_ORDERS (HL)')) == 1


# ================================================================ M4: entry pacing alarm
async def test_m4_entries_paused_over_three_minutes_alarm_once_an_hour(venue, db, creds, notes, fast_sleep, clockm):
    user, signal = make_user(db, creds), make_signal(db)
    loop_ = htl.HostedTradingLoop(FakePool(db))
    title = 'ENTRY_PACED_BY_WEIGHT (HL)'

    async def paused_at(t):
        clockm[0] = 1000.0 + t
        hl_rate.charge(1000, 'guardian')
        assert await loop_.execute_trade(user, signal) is False
    for t in range(0, 181, 30):
        await paused_at(t)
    assert mailed(notes, title) == []
    await paused_at(200)
    assert len(mailed(notes, title)) == 1
    for t in range(230, 3600, 30):
        await paused_at(t)
    assert len(mailed(notes, title)) == 1
    for t in range(3600, 3900, 30):
        await paused_at(t)
    assert len(mailed(notes, title)) == 2 and venue.order_calls() == []


async def test_m4_a_gap_without_pausing_restarts_the_three_minutes(venue, db, creds, notes, fast_sleep, clockm):
    user, signal = make_user(db, creds), make_signal(db)
    loop_ = htl.HostedTradingLoop(FakePool(db))
    for t in (0.0, 1000.0):
        clockm[0] = 1000.0 + t
        hl_rate.charge(1000, 'guardian')
        assert await loop_.execute_trade(user, signal) is False
    assert mailed(notes, 'ENTRY_PACED_BY_WEIGHT (HL)') == []


# ================================================================ M8: a refused rung stops the share ladder
async def test_m8_a_refused_before_send_stops_the_share_ladder(loop, db, venue, creds):
    row, _, _, _ = arm(db, venue, creds, venue_qty=150.0)
    calls = []

    class Refusing(htl._FillMeter):
        async def before_send(self, cloid, qty):
            calls.append(qty)
            return False
    info, ex, w = loop.get_or_create_exchange(db.users[7])
    meter = Refusing(ex, FakePool(db), row['id'])
    await loop._close_share(meter, info, w, 'ADA', False, 100.0)
    assert len(calls) == 1 and close_orders(venue) == []


async def test_m8_a_plan_made_before_another_close_fill_sends_nothing(loop, db, venue, creds):
    row, _, _, mid = arm(db, venue, creds, venue_qty=150.0)
    _, ex, _ = loop.get_or_create_exchange(db.users[7])
    meter = htl._FillMeter(ex, FakePool(db), row['id'], planned=0)
    db.positions[row['id']]['close_fill_qty'] = 40          # another process counted a fill since the plan
    cloid = hl_orders.make_cloid(hl_orders.Leg.CLOSE, row['id'], 1)
    assert await meter.before_send(cloid, 100.0) is False
    assert db.job(row['id'])['pending_cloid'] is None
    meter = htl._FillMeter(ex, FakePool(db), row['id'], planned=40)
    assert await meter.before_send(cloid, 60.0) is True
    assert await meter.settle(cloid, 20.0) is True
    assert await meter.before_send(hl_orders.make_cloid(hl_orders.Leg.CLOSE, row['id'], 2), 40.0) is True


# ================================================================ M9: the next rung never takes more than is left
async def test_m9_after_a_partial_fill_only_the_rest_of_the_quantity_is_sold(venue, db, creds, notes, fast_sleep):
    venue.set_position(WALLET, 'ADA', 300.0, 0.5)           # 100 ours, 200 the customer's
    venue.ioc_fill_cap = 60.0
    ex, info = fake_hl.Exchange(fake_hl.Account.from_key('k'), account_address=WALLET), fake_hl.Info(skip_ws=True)
    await htl.hl_close_with_verification(ex, info, WALLET, 'ADA', False, 100.0, round)
    assert [a[3] for a in venue.order_calls()] == [100.0, 40.0] and venue.szi(WALLET, 'ADA') == 200.0


# ================================================================ M10: attempts count only sent orders
async def test_m10_an_unreadable_position_retries_uncounted_and_alarms_once(loop, db, venue, creds, notes):
    row, _, _, _ = arm(db, venue, creds)
    venue.script('user_state', lambda *a: TimeoutError('HL read timeout'))
    for _ in range(8):
        await loop.process_close_jobs()
    job = db.job(row['id'])
    assert (job['status'], job['attempts']) == ('pending', 0) and close_orders(venue) == []
    assert len(mailed(notes, 'CLOSE_WAITING (HL)')) == 1 and db.errors('CLOSE_WAITING')


async def test_m10_a_close_that_could_not_be_sent_is_not_counted(loop, db, venue, creds, notes):
    row, _, _, _ = arm(db, venue, creds)
    venue.script('all_mids', lambda *a: ConnectionError('down'))
    for _ in range(8):
        await loop.process_close_jobs()
    job = db.job(row['id'])
    assert (job['status'], job['attempts']) == ('pending', 0) and close_orders(venue) == []
    assert len(mailed(notes, 'CLOSE_WAITING (HL)')) == 1


async def test_m10_an_exception_before_any_order_is_not_counted_and_is_alarmed(loop, db, venue, creds, notes,
                                                                               monkeypatch):
    row, _, _, _ = arm(db, venue, creds)

    async def boom(job):
        raise RuntimeError('boom')
    monkeypatch.setattr(loop, '_execute_close_body', boom)
    for _ in range(3):
        await loop.process_close_jobs()
    assert db.job(row['id'])['attempts'] == 0
    assert len(mailed(notes, 'CLOSE_JOB_EXCEPTION (HL)')) == 1


# ================================================================ S1 / M4: unreadable fills
def no_fills(venue):
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))


async def test_s1_unreadable_fills_with_a_short_live_position_send_nothing(loop, db, venue, creds, notes):
    """live <= our remainder is not a proof: our stop may have sold and the customer bought."""
    row, sl, tp, _ = arm(db, venue, creds)
    venue.external_cancel(wallet(7), sl)
    venue.set_position(wallet(7), 'ADA', 80.0, 0.5)
    no_fills(venue)
    await loop.process_close_jobs()
    assert close_orders(venue) == [] and venue.szi(wallet(7), 'ADA') == 80.0
    assert db.job(row['id'])['status'] == 'pending' and db.job(row['id'])['attempts'] == 0
    assert len(mailed(notes, 'CLOSE_UNJUDGEABLE (HL)')) == 1 and db.errors('CLOSE_UNJUDGEABLE')
    assert tp in [o['oid'] for o in venue.orders(wallet(7))]


async def test_s1_both_legs_resting_in_full_prove_nothing_of_ours_filled(loop, db, venue, creds, notes):
    row, sl, tp, _ = arm(db, venue, creds, venue_qty=150.0)
    no_fills(venue)
    await loop.process_close_jobs()
    await loop.process_close_jobs()                        # our share is closed by our own fills: the job ends
    assert venue.szi(wallet(7), 'ADA') == 50.0 and db.job(row['id'])['status'] == 'done'
    assert venue.orders(wallet(7)) == []


async def test_s1_a_partly_filled_leg_is_no_proof(loop, db, venue, creds, notes):
    row, sl, tp, _ = arm(db, venue, creds)
    for o in venue.acct(wallet(7))['orders']:
        if o['oid'] == tp:
            o['sz'] = '60.0'
    no_fills(venue)
    await loop.process_close_jobs()
    assert close_orders(venue) == [] and db.job(row['id'])['status'] == 'pending'


async def test_m4_an_unjudgeable_close_backs_off_growing_to_ten_minutes(loop, db, venue, creds, notes, clockm):
    row, sl, _, _ = arm(db, venue, creds)
    venue.external_cancel(wallet(7), sl)
    no_fills(venue)
    reads = []
    for t in range(0, 3000, 10):
        clockm[0] = 1000.0 + t
        before = venue.names('info').count('user_fills_by_time')
        await loop.process_close_jobs()
        if venue.names('info').count('user_fills_by_time') > before:
            reads.append(t)
    gaps = [b - a for a, b in zip(reads, reads[1:])]
    assert gaps[:5] == [30, 60, 120, 240, 480] and set(gaps[5:]) == {600}
    assert len(mailed(notes, 'CLOSE_UNJUDGEABLE (HL)')) == 1


# ================================================================ P1: an unreadable SL / TP is asked about again
def faulted(venue, leg, times=1):
    left = [times]

    def order(a, c, b, sz, px, ot, ro):
        if 'trigger' in ot and ot['trigger']['tpsl'] == leg and left[0]:
            left[0] -= 1
            venue.fault('accepted_then_raised')
        return NotImplemented
    venue.script('order', order)


def lookups(venue):
    return venue.names('info').count('query_order_by_cloid')


async def test_p1_a_status_that_comes_back_is_read_and_nothing_is_re_sent(venue, db, creds, notes, fast_sleep):
    faulted(venue, 'sl')
    venue.script('query_order_by_cloid', lambda *a: ConnectionError('down'), times=3)
    loop_ = htl.HostedTradingLoop(FakePool(db))
    assert await loop_.execute_trade(make_user(db, creds), make_signal(db)) is True
    assert lookups(venue) == 4 and len(stopped(venue)) == 1
    assert rows(db)[0]['sl_order_id'] == str(stopped(venue)[0]['oid'])


async def test_p1_an_unreadable_outcome_is_asked_five_times_then_returned_unknown(venue, db, creds, notes,
                                                                                  fast_sleep):
    faulted(venue, 'sl')
    venue.script('query_order_by_cloid', lambda *a: ConnectionError('down'))
    before = hl_rate.window()[0]
    loop_ = htl.HostedTradingLoop(FakePool(db))
    assert await loop_.execute_trade(make_user(db, creds), make_signal(db)) is False
    assert lookups(venue) == 5 and len(stopped(venue)) == 1
    assert hl_rate.window()[0] - before >= 5 * hl_orders.W_ORDER_STATUS


@pytest.mark.parametrize('mode', ['shadow', 'enforce', 'off'])
async def test_p1_an_unreadable_tp_never_closes_a_position_whose_stop_rests(mode, venue, db, creds, notes,
                                                                            fast_sleep, monkeypatch):
    monkeypatch.setenv('GUARDIAN_MODE', mode)
    faulted(venue, 'tp')
    venue.script('query_order_by_cloid', lambda *a: ConnectionError('down'))
    loop_ = htl.HostedTradingLoop(FakePool(db))
    assert await loop_.execute_trade(make_user(db, creds), make_signal(db)) is True
    assert venue.szi(WALLET, 'ADA') == 4000.0 and len(stopped(venue)) == 1
    assert not [a for a in venue.order_calls() if 'limit' in a[5] and a[6]]
    assert (rows(db)[0]['status'], rows(db)[0]['tp_order_id']) == ('open', None)
    assert db.errors('TP_PLACE_UNKNOWN')


# ================================================================ P5: request timeouts
def recording(cls, seen):
    if cls is fake_hl.Info:
        class Info(cls):
            def __init__(self, base_url=None, skip_ws=False, meta=None, spot_meta=None, perp_dexs=None,
                         timeout=None):
                seen.append(('Info', timeout))
                super().__init__(base_url, skip_ws, meta, spot_meta, perp_dexs, timeout)
        return Info

    class Exchange(cls):
        def __init__(self, wallet, base_url=None, meta=None, vault_address=None, account_address=None,
                     spot_meta=None, perp_dexs=None, timeout=None):
            seen.append(('Exchange', timeout))
            super().__init__(wallet, base_url, meta, vault_address, account_address, spot_meta, perp_dexs, timeout)
    return Exchange


def test_p5_the_trading_loops_clients_have_a_timeout(venue, db, creds, monkeypatch):
    seen = []
    monkeypatch.setattr(htl, 'Info', recording(fake_hl.Info, seen))
    monkeypatch.setattr(htl, 'Exchange', recording(fake_hl.Exchange, seen))
    htl.HostedTradingLoop(FakePool(db)).get_or_create_exchange(make_user(db, creds))
    assert seen == [('Info', htl.HL_TIMEOUT_S), ('Exchange', htl.HL_TIMEOUT_S)] and htl.HL_TIMEOUT_S == 10


async def test_p5_the_monitors_clients_have_a_timeout(venue, db, creds, monkeypatch):
    from cryptography.fernet import Fernet
    import position_monitor as pm
    user = make_user(db, creds)
    seen = []
    monkeypatch.setattr(pm, 'cipher', Fernet(os.environ['CREDENTIALS_ENCRYPTION_KEY'].encode()))
    monkeypatch.setattr(pm, 'Info', recording(fake_hl.Info, seen))
    monkeypatch.setattr(pm, 'Exchange', recording(fake_hl.Exchange, seen))
    await pm.PositionMonitor(FakePool(db)).get_exchange(user['api_key'], user['hl_private_key_encrypted'],
                                                        user['hl_wallet_address'])
    assert sorted(seen) == [('Exchange', pm.HL_TIMEOUT_S), ('Info', pm.HL_TIMEOUT_S)] and pm.HL_TIMEOUT_S == 10


# ================================================================ P6: signing actions hold the Exchange's lock
class Locked(fake_hl.Exchange):
    held = []

    def cancel(self, name, oid):
        self.held.append(hl_orders.exchange_lock(self).locked())
        return super().cancel(name, oid)

    def update_leverage(self, leverage, name, is_cross=True):
        self.held.append(hl_orders.exchange_lock(self).locked())
        return super().update_leverage(leverage, name, is_cross)


async def test_p6_cancel_and_update_leverage_hold_the_signing_lock(venue, db, creds, notes, fast_sleep):
    Locked.held = []
    ex = Locked(fake_hl.Account.from_key('k'), account_address=WALLET)
    oid = venue.add_order(WALLET, 'ADA', 'A', 1.0, 0.4)
    assert await order_utils.cancel_order_with_retry(ex, 'ADA', oid) is True
    assert await order_utils.cancel_order_verified(ex, 'ADA', oid) is True
    htl.HostedTradingLoop(FakePool(db))._set_leverage(ex, 3, 'ADA')
    assert Locked.held == [True, True, True]


# ================================================================ P7: a stale close cloid is never sent
def test_p7_a_close_cloid_older_than_a_minute_sends_nothing(venue, monkeypatch):
    venue.set_position(WALLET, 'ADA', 100.0, 0.5)
    ex = fake_hl.Exchange(fake_hl.Account.from_key('k'), account_address=WALLET)
    monkeypatch.setattr(order_utils, '_wall', lambda: 1_790_000_000.0)
    old = hl_orders.make_cloid(hl_orders.Leg.CLOSE, 1, 1_790_000_000_000 - htl.CLOSE_SEND_MAX_MS - 1)
    assert htl._submit_rung(ex, 'ADA', False, 100.0, 0.49, old, 'trading') is None
    assert venue.order_calls() == [] and venue.szi(WALLET, 'ADA') == 100.0
    fresh = hl_orders.make_cloid(hl_orders.Leg.CLOSE, 1, 1_790_000_000_000)
    assert htl._submit_rung(ex, 'ADA', False, 100.0, 0.49, fresh, 'trading') is not None
    assert len(venue.order_calls()) == 1


# ================================================================ P8: the allowlist size at start-up
@pytest.mark.parametrize('raw, size', [(None, '0'), ('7, 8,a@b.com', '3'), ('*', 'everyone')])
def test_p8_the_allowlist_size_is_logged_without_the_names(raw, size, venue, monkeypatch, caplog):
    monkeypatch.delenv('ENTRY_USER_ALLOWLIST', raising=False)
    if raw is not None:
        monkeypatch.setenv('ENTRY_USER_ALLOWLIST', raw)
    import logging
    logging.disable(logging.NOTSET)
    with caplog.at_level(logging.INFO):
        htl.HostedTradingLoop(FakePool(FakeDB()))
    [line] = [r.getMessage() for r in caplog.records if 'ENTRY_USER_ALLOWLIST' in r.getMessage()]
    assert line.endswith(size) and 'a@b.com' not in line
