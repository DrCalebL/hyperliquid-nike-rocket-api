"""
Wave 3 T7: the BNB hold goes through the same entry pipeline as ADA: its own claim, size, stop and no TP; ADA and a
hold may stand side by side; a hold problem never stops ADA.
"""
import asyncio
import threading
import time
from datetime import timedelta

import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_close import CloseDB  # noqa: F401
from tests.fakes.fake_hl import creds, err_status, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_hold import HoldDB, add_bnb, offer
from tests.fakes.fake_pool import FakePool
from tests.test_entry_kill_recovery import (Kill, _clean, make_user, make_signal, tapped, wallet_of)  # noqa: F401

import follower_guard
import hl_rate
import order_utils
import hosted_trading_loop as htl

UID, WALLET = 7, wallet_of(7)
MTID = 'a' * 32


@pytest.fixture
def db():
    return HoldDB()


@pytest.fixture(autouse=True)
def _on(monkeypatch):
    monkeypatch.setenv('HOLD_ENABLED', '1')
    monkeypatch.setenv('GUARDIAN_MODE', 'enforce')
    monkeypatch.setenv('HOLD_USER_ALLOWLIST', '*')


def now_ms():
    return int(time.time() * 1000)


def setup(db, venue, creds, uid=UID, mtid=MTID, mark=600.0, **bnb):
    make_user(db, creds, uid)
    add_bnb(venue, mark, **bnb)
    return offer(db, uid, mtid, now_ms(), 600.0, 540.0, 0.02, 1.0)


def bnb_orders(venue, uid=UID):
    return venue.orders(wallet_of(uid), 'BNB')


def entry_iocs(venue, coin='BNB', uid=UID):
    return [a for a in venue.order_calls() if a[0] == wallet_of(uid) and a[1] == coin and 'limit' in a[5] and not a[6]]


def hold_rows(db, uid=UID):
    return [r for r in db.positions.values() if r.get('kind') == 'hold' and r['user_id'] == uid]


def running(loop):
    return [task for task, _ in loop._hold_running.values()]


async def settle(loop):
    await asyncio.gather(*running(loop))
    await asyncio.gather(*list(order_utils._BACKGROUND_TASKS))     # the alarms sent beside the cycle


async def cycle(loop):
    """One poll cycle, and the hold tasks it started (the cycle itself never waits for them)."""
    await loop.poll_and_execute()
    await settle(loop)
    return loop


async def poll(db):
    return await cycle(htl.HostedTradingLoop(FakePool(db)))


def assert_hold_open(db, venue, qty, uid=UID, stop=540.0):
    [row] = [r for r in hold_rows(db, uid) if r['status'] == 'open']
    assert row['target_tp'] is None and row['tp_order_id'] is None and float(row['quantity']) == qty
    [sl] = bnb_orders(venue, uid)
    assert str(sl['oid']) == row['sl_order_id'] and float(sl['triggerPx']) == stop and sl['reduceOnly']
    assert venue.szi(wallet_of(uid), 'BNB') == qty


async def test_a_re_offer_on_an_old_signal_enters_at_the_new_mark_with_the_original_stop(db, venue, creds, notes,
                                                                                         fast_sleep):
    d = setup(db, venue, creds, mark=630.0)
    db.signals[d['signal_id']]['created_at'] -= timedelta(days=5)
    await poll(db)
    assert_hold_open(db, venue, 2.222)                     # 2% of 10000 over 630 - 540
    assert hold_rows(db)[0]['entry_fill_price'] != 600.0 and d['acknowledged']
    assert not any('TP' in t for t, _, _ in notes)


async def test_an_err_leverage_reply_means_no_entry(db, venue, creds, notes, fast_sleep):
    d = setup(db, venue, creds)
    venue.script('update_leverage', lambda *a: {'status': 'err', 'response': 'no'})
    await poll(db)
    assert entry_iocs(venue) == [] and hold_rows(db) == [] and not d['acknowledged']


@pytest.mark.parametrize('case', ['sitout', 'closed_trade', 'failed_delivery', 'same_leader_open', 'same_leader_ended',
                                  'recovering'])
async def test_an_offer_that_must_not_be_taken_is_not_claimed(case, db, venue, creds, notes, fast_sleep):
    d = setup(db, venue, creds)
    if case == 'sitout':
        db.sitouts[(UID, MTID)] = 'STOPPED_OUT'
    elif case == 'closed_trade':
        db.add_master_close(MTID, symbol='BNB/USDT')
    elif case == 'failed_delivery':
        d['failed'] = True
    elif case == 'recovering':
        db.add_position(user_id=UID, status='needs_recovery', entry_order_id='pending-entry')
    else:
        other = db.add_signal('old', strategy='hold')
        other.update(hold_leader_trade_id='leader-' + MTID, master_trade_id='b' * 32)
        db.add_position(user_id=UID, signal_id=other['id'], kind='hold', hl_coin='BNB', symbol='BNB/USDT',
                        status='open' if case == 'same_leader_open' else 'closed')
    await poll(db)
    loop = htl.HostedTradingLoop(FakePool(db))
    assert (await loop._claim_delivery(d['id'], UID, 'hold'))[0] is False
    assert entry_iocs(venue) == [] and not d['acknowledged']


async def test_two_users_share_the_volume_cap(db, venue, creds, notes, fast_sleep):
    setup(db, venue, creds, day_volume=60_000)             # 5% of it = 5 BNB at 600
    make_user(db, creds, 8)
    offer(db, 8, MTID, now_ms(), 600.0, 540.0, 0.02, 1.0)
    await poll(db)
    sizes = sorted(float(r['quantity']) for r in db.positions.values())
    assert sizes == [1.667, 3.333]


async def test_a_raising_hold_poll_leaves_ada_and_closes_running(db, venue, creds, notes, fast_sleep):
    setup(db, venue, creds, uid=8, mtid='c' * 32)
    make_signal(db, uid=8)
    db.fail_next.append(('hle:pending_holds', RuntimeError('boom')))
    await poll(db)
    assert entry_iocs(venue, 'ADA', 8) and not entry_iocs(venue, 'BNB', 8)
    assert db.errors('HOLD_POLL_ERROR')


async def test_ada_goes_first_and_the_hold_enters_beside_it(db, venue, creds, notes, fast_sleep):
    setup(db, venue, creds)
    make_signal(db)
    await poll(db)
    assert [a[1] for a in venue.order_calls() if 'limit' in a[5] and not a[6]] == ['ADA', 'BNB']
    assert_hold_open(db, venue, 3.333)
    assert venue.szi(WALLET, 'ADA') > 0 and len(venue.orders(WALLET, 'ADA')) == 2


async def test_an_unclaimable_ada_delivery_does_not_starve_the_hold(db, venue, creds, notes, fast_sleep):
    setup(db, venue, creds)
    signal = make_signal(db)
    next(s for s in db.signals.values() if s['signal_id'] == signal['signal_id'])['symbol'] = 'BTC/USDT'
    await poll(db)
    assert_hold_open(db, venue, 3.333)


async def test_a_mode_that_leaves_enforce_between_poll_and_claim_enters_nothing(db, venue, creds, notes, fast_sleep,
                                                                               monkeypatch):
    d = setup(db, venue, creds)
    real = htl.HostedTradingLoop._refused_before_claim

    async def leave(self, *a, **k):
        monkeypatch.setenv('GUARDIAN_MODE', 'shadow')
        return await real(self, *a, **k)
    monkeypatch.setattr(htl.HostedTradingLoop, '_refused_before_claim', leave)
    await poll(db)
    assert venue.order_calls() == [] and not d['acknowledged']


async def test_a_requested_hold_that_is_not_effective_alarms_once_an_hour(db, venue, creds, notes, fast_sleep,
                                                                         monkeypatch):
    d = setup(db, venue, creds)
    monkeypatch.setenv('GUARDIAN_MODE', 'shadow')
    loop = await poll(db)
    await cycle(loop)
    assert len(db.errors('HOLD_NOT_EFFECTIVE')) == 1 and not d['acknowledged']
    assert [t for t, _, _ in notes].count('HOLD_NOT_EFFECTIVE (HL)') == 1


@pytest.mark.parametrize('env', ['ENTRY_USER_ALLOWLIST', 'HOLD_USER_ALLOWLIST'])
async def test_a_hold_needs_both_allowlists(env, db, venue, creds, notes, fast_sleep, monkeypatch):
    d = setup(db, venue, creds)
    monkeypatch.setenv(env, '999')
    await poll(db)
    assert venue.order_calls() == [] and not d['acknowledged']


@pytest.mark.parametrize('days,entered', [(20, False), (31, True), (None, True)])
async def test_a_hold_needs_30_days_of_key(days, entered, db, venue, creds, notes, fast_sleep):
    setup(db, venue, creds)
    if days:
        db.users[UID]['api_wallet_expires_at'] = db.now() + timedelta(days=days)
    await poll(db)
    assert bool(entry_iocs(venue)) is entered


async def test_a_user_in_flight_keeps_the_delivery_unclaimed(db, venue, creds, notes, fast_sleep):
    d = setup(db, venue, creds)
    token = follower_guard.mark(UID)
    await poll(db)
    assert venue.order_calls() == [] and not d['acknowledged']
    follower_guard.clear(UID, token)
    await poll(db)
    assert_hold_open(db, venue, 3.333)


async def test_a_hold_signal_is_never_entered_as_ada(db, venue, creds, notes, fast_sleep):
    setup(db, venue, creds)
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop.get_pending_signals_batched() == []
    assert await loop.execute_trade(make_user(db, creds), {'signal_id': 'x', 'strategy': 'hold'}) is False
    assert venue.order_calls() == []


async def test_a_price_at_the_stop_margin_is_not_entered(db, venue, creds, notes, fast_sleep):
    setup(db, venue, creds)
    venue.script('all_mids', lambda *a: {'BNB': '545.0', 'ADA': '0.5'})       # under 540 x 1.01
    await poll(db)
    assert entry_iocs(venue) == [] and db.errors('ENTRY_PRICE_PAST_LEVEL')


async def test_a_refused_size_is_reported_and_uses_the_delivery_up(db, venue, creds, notes, fast_sleep):
    d = setup(db, venue, creds, mark=543.0)
    await poll(db)
    assert db.errors('HOLD_MARK_NEAR_STOP') and d['acknowledged'] and venue.order_calls() == []
    assert [t for t, _, _ in notes].count('HOLD_MARK_NEAR_STOP (HL)') == 1


async def test_an_unreadable_market_releases_the_delivery(db, venue, creds, notes, fast_sleep):
    d = setup(db, venue, creds)
    venue.script('meta_and_asset_ctxs', lambda *a: TimeoutError('read timed out'))
    await poll(db)
    assert not d['acknowledged'] and venue.order_calls() == [] and db.errors('HOLD_INPUT_UNREADABLE')


async def test_a_rejected_stop_closes_the_hold_and_counts_it(db, venue, creds, notes, fast_sleep):
    setup(db, venue, creds)
    venue.script('order', lambda *a: err_status('nope') if 'trigger' in a[5] else NotImplemented)
    await poll(db)
    [row] = hold_rows(db)
    assert venue.szi(WALLET, 'BNB') == 0 and float(row['close_fill_qty']) == 3.333


# ---------------------------------------------------------------- ADA beside a hold: both stops
def open_hold(db, venue, creds, qty, stop=540.0):
    make_user(db, creds)
    add_bnb(venue, 600.0)
    venue.set_position(WALLET, 'BNB', qty, 600.0)
    sl = venue.add_order(WALLET, 'BNB', 'A', qty, 540.0, 'Stop Market')
    db.add_position(user_id=UID, symbol='BNB/USDT', hl_coin='BNB', quantity=qty, kind='hold', sl_order_id=str(sl),
                    target_sl=stop, target_tp=None)


@pytest.mark.parametrize('qty,stop,entered', [(2.0, 540.0, True), (200.0, 540.0, False), (2.0, None, False)])
async def test_ada_beside_a_hold_needs_room_for_both_stops(qty, stop, entered, db, venue, creds, notes, fast_sleep):
    open_hold(db, venue, creds, qty, stop)
    signal = make_signal(db)
    await poll(db)
    assert bool(entry_iocs(venue, 'ADA')) is entered
    assert bool(db.errors('ENTRY_MARGIN_STRESS')) is not entered
    assert db.deliveries[signal['delivery_id']]['acknowledged'] is True
    assert venue.szi(WALLET, 'BNB') == qty


async def test_an_unreadable_mark_beside_a_hold_releases_ada(db, venue, creds, notes, fast_sleep):
    open_hold(db, venue, creds, 2.0)
    signal = make_signal(db)
    venue.marks['BNB'] = 0
    await poll(db)
    assert entry_iocs(venue, 'ADA') == [] and not db.deliveries[signal['delivery_id']]['acknowledged']
    assert db.errors('HOLD_INPUT_UNREADABLE') and not db.errors('ENTRY_MARGIN_STRESS')


# ---------------------------------------------------------------- the process dies anywhere
def world(creds, beside_ada):
    db, venue = HoldDB(), fake_hl.FakeVenue()
    fake_hl.VENUE = venue
    follower_guard._inflight.clear()
    setup(db, venue, creds)
    if beside_ada:
        venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
        sl = venue.add_order(WALLET, 'ADA', 'A', 4000.0, 0.45, 'Stop Market')
        tp = venue.add_order(WALLET, 'ADA', 'A', 4000.0, 0.55, 'Take Profit Limit')
        db.add_position(user_id=UID, quantity=4000.0, sl_order_id=str(sl), tp_order_id=str(tp))
    return db, venue


@pytest.mark.parametrize('beside_ada', [False, True])
async def test_a_kill_anywhere_leaves_a_row_for_every_bnb_and_never_two_entries(beside_ada, db, venue, creds, notes,
                                                                                fast_sleep):
    points = []
    d, v = world(creds, beside_ada)
    loop = htl.HostedTradingLoop(FakePool(d))
    with tapped(d, v, lambda *p: points.append(p)):
        await cycle(loop)
    assert_hold_open(d, v, 3.333)
    for n in range(len(points)):
        d, v = world(creds, beside_ada)
        loop, seen = htl.HostedTradingLoop(FakePool(d)), [0]

        def kill(*p, n=n):
            seen[0] += 1
            if seen[0] == n + 1:
                raise Kill()
        with tapped(d, v, kill):
            try:
                await cycle(loop)
            except Kill:
                pass
        follower_guard._inflight.clear()
        await poll(d)                                                         # the restarted process
        covered = [r for r in hold_rows(d) if r['status'] in ('open', 'needs_recovery')]
        assert len(entry_iocs(v)) <= 1, (n, points[n])
        assert len(covered) <= 1 and (not v.szi(WALLET, 'BNB') or covered), (n, points[n])
        assert not [r for r in covered if r['status'] == 'open' and not bnb_orders(v)], (n, points[n])
        if beside_ada:
            assert v.szi(WALLET, 'ADA') == 4000.0 and len(v.orders(WALLET, 'ADA')) == 2, (n, points[n])


# ---------------------------------------------------------------- the hold leg is its own task (fix F2)
class Stuck:
    """Every stop order of `users` hangs in its thread until release()."""

    def __init__(self, venue, *users):
        self.event, self.waiting = threading.Event(), set()
        wallets = {wallet_of(u) for u in users}

        def reply(*a):
            if a[0] in wallets and 'trigger' in a[5]:
                self.waiting.add(a[0])
                self.event.wait(20)
            return NotImplemented
        venue.script('order', reply)

    def release(self):
        self.event.set()


async def until(condition, seconds=15.0):
    end = time.monotonic() + seconds
    while not condition():
        assert time.monotonic() < end, 'timed out'
        await asyncio.sleep(0.01)


def holders(db, venue, creds, uids, **bnb):
    for uid in uids:
        setup(db, venue, creds, uid=uid, **bnb)


def claimed_holds(db, uids):
    return [u for u in uids if entry_done(db, u)]


def entry_done(db, uid):
    return any(d['acknowledged'] and d['user_id'] == uid and d.get('offer_ms') for d in db.deliveries.values())


async def test_a_stuck_hold_holds_up_no_close_job_and_no_ada_entry(db, venue, creds, notes, fast_sleep):
    holders(db, venue, creds, [UID])
    stuck = Stuck(venue, UID)
    loop = htl.HostedTradingLoop(FakePool(db))
    try:
        await asyncio.wait_for(loop.poll_and_execute(), 5)
        await until(lambda: stuck.waiting)
        [first] = running(loop)
        make_user(db, creds, 8)
        make_signal(db, uid=8)
        venue.set_position(wallet_of(9), 'ADA', 100.0, 0.5)
        make_user(db, creds, 9)
        closing = db.add_signal('closing')
        closing['master_trade_id'] = 'd' * 32
        row = db.add_position(user_id=9, signal_id=closing['id'])
        db.add_master_close('d' * 32)
        db.add_job(row['id'], 9, 'd' * 32)
        await asyncio.wait_for(loop.poll_and_execute(), 5)
        assert db.job(row['id'])['status'] == 'done' and entry_iocs(venue, 'ADA', 8)
        assert running(loop) == [first] and not first.done()                  # never started twice
    finally:
        stuck.release()
    await settle(loop)
    assert_hold_open(db, venue, 3.333)


async def test_a_later_offer_does_not_wait_for_the_slowest_customer(db, venue, creds, notes, fast_sleep):
    holders(db, venue, creds, [21, 22, 23])
    stuck = Stuck(venue, 23)
    loop = htl.HostedTradingLoop(FakePool(db, yields=True))
    try:
        await loop.poll_and_execute()
        await until(lambda: stuck.waiting)
        holders(db, venue, creds, [40])
        await loop.poll_and_execute()
        await until(lambda: entry_iocs(venue, 'BNB', 40))
    finally:
        stuck.release()
    await settle(loop)


async def test_a_stuck_customer_holds_one_of_four_places(db, venue, creds, notes, fast_sleep):
    users = [UID, 8, 9, 10, 11, 12]
    holders(db, venue, creds, users)
    stuck = Stuck(venue, 12)                                   # the newest delivery: it takes a place first
    loop = htl.HostedTradingLoop(FakePool(db))
    try:
        for _ in range(3):
            await loop.poll_and_execute()
            await until(lambda: len(running(loop)) <= 1)
        assert len([r for r in db.positions.values() if r['status'] == 'open']) == 5
        assert len(running(loop)) == 1
    finally:
        stuck.release()
    await settle(loop)


async def test_customers_who_are_always_refused_do_not_keep_the_places(db, venue, creds, notes, fast_sleep,
                                                                      monkeypatch):
    users = [21, 22, 23, 24, 25]
    holders(db, venue, creds, users)
    monkeypatch.setenv('HOLD_USER_ALLOWLIST', '21')            # the oldest delivery: last in entry order
    loop = htl.HostedTradingLoop(FakePool(db))
    await cycle(loop)
    await cycle(loop)
    assert entry_iocs(venue, 'BNB', 21)


async def test_customers_refused_without_a_venue_read_take_no_place_and_are_reported_once(db, venue, creds, notes,
                                                                                        fast_sleep):
    users = list(range(100, 200))
    holders(db, venue, creds, users)
    allowed, refused = users[0], users[1:]
    for uid in refused:
        db.users[uid]['api_wallet_expires_at'] = db.now() + timedelta(days=20)
    for d in db.deliveries.values():
        if d['user_id'] == allowed:
            d['delivered_at'] -= timedelta(seconds=30)          # last in entry order
    loop = htl.HostedTradingLoop(FakePool(db))
    await loop.poll_and_execute()
    assert allowed in loop._hold_running                        # started by the first cycle
    await settle(loop)
    await cycle(loop)
    assert entry_iocs(venue, 'BNB', allowed)
    assert len(db.errors('ENTRY_KEY_EXPIRING')) == 99 and len(mails(notes, 'ENTRY_KEY_EXPIRING (HL)')) == 99
    assert not any(entry_done(db, u) for u in refused)


async def test_the_cycle_does_not_wait_for_the_mail_of_a_refused_customer(db, venue, creds, notes, fast_sleep,
                                                                          monkeypatch):
    holders(db, venue, creds, [21])
    db.users[21]['api_wallet_expires_at'] = db.now() + timedelta(days=20)
    gate = asyncio.Event()

    async def hung(*a, **k):
        await gate.wait()
    monkeypatch.setattr(htl, 'notify_admin', hung)
    loop = htl.HostedTradingLoop(FakePool(db))
    try:
        await asyncio.wait_for(loop.poll_and_execute(), 2)
    finally:
        gate.set()
    await settle(loop)
    assert db.errors('ENTRY_KEY_EXPIRING')


async def test_a_hung_pending_read_releases_the_cycle_within_its_own_limit(db, venue, creds, notes, fast_sleep,
                                                                           monkeypatch):
    monkeypatch.setattr(htl, 'HOLD_POLL_TIMEOUT_S', 0.2, raising=False)
    holders(db, venue, creds, [21])
    loop = htl.HostedTradingLoop(HangPool(db, 'hle:pending_holds'))
    await asyncio.wait_for(loop.poll_and_execute(), 2)
    await settle(loop)
    assert db.errors('HOLD_POLL_ERROR') and not entry_iocs(venue, 'BNB', 21)
    await cycle(loop)
    assert entry_iocs(venue, 'BNB', 21)


async def test_a_hung_metadata_reload_releases_the_cycle_within_its_own_limit(db, venue, creds, notes, fast_sleep,
                                                                              monkeypatch):
    monkeypatch.setattr(htl, 'HOLD_POLL_TIMEOUT_S', 0.2, raising=False)
    holders(db, venue, creds, [21])
    loop = htl.HostedTradingLoop(FakePool(db))
    loop.asset_meta.pop('BNB', None)
    gate = threading.Event()
    monkeypatch.setattr(loop, '_load_asset_meta', lambda: gate.wait(10))
    try:
        await asyncio.wait_for(loop.poll_and_execute(), 2)
        await settle(loop)
    finally:
        gate.set()
    assert db.errors('HOLD_POLL_ERROR') and not db.errors('HOLD_MARKET_MISSING')
    assert not entry_iocs(venue, 'BNB', 21)


async def test_at_most_four_holds_at_once_and_none_starts_during_an_ada_run(db, venue, creds, notes, fast_sleep):
    users = [21, 22, 23, 24, 25, 26]
    holders(db, venue, creds, users)
    holds, ada = Stuck(venue, *users), None
    loop = htl.HostedTradingLoop(FakePool(db))
    try:
        await loop.poll_and_execute()
        await until(lambda: len(holds.waiting) == 4)
        await loop.poll_and_execute()
        assert len(running(loop)) == 4 and len(claimed_holds(db, users)) == 4
        make_user(db, creds, 8)
        make_signal(db, uid=8)
        ada = Stuck(venue, 8)
        run = asyncio.ensure_future(loop.poll_and_execute())
        await until(lambda: ada.waiting)                       # the ADA run is active
        holds.release()                                        # four places come free
        await settle(loop)
        await asyncio.sleep(0.2)
        assert len(claimed_holds(db, users)) == 4 and not running(loop)
        ada.release()
        await run
        await settle(loop)
    finally:
        holds.release()
        if ada:
            ada.release()
    assert len(claimed_holds(db, users)) == 6 and entry_iocs(venue, 'ADA', 8)


async def test_a_hold_waiting_for_the_entry_lock_gives_way_to_ada(db, venue, creds, notes, fast_sleep):
    d = setup(db, venue, creds)
    loop = htl.HostedTradingLoop(FakePool(db))
    await loop._entry_lock.acquire()
    await loop.poll_and_execute()
    await until(lambda: loop._entry_lock._waiters)             # the hold customer waits at the lock
    assert not follower_guard.is_inflight(UID)                 # queuing blocks nobody else of this user
    loop._ada_idle.clear()                                     # an ADA run starts
    loop._entry_lock.release()
    await settle(loop)
    assert venue.order_calls() == [] and not d['acknowledged'] and not follower_guard.is_inflight(UID)


async def test_a_queued_hold_blocks_neither_the_users_close_nor_his_ada_entry(db, venue, creds, notes, fast_sleep):
    d = setup(db, venue, creds)
    venue.set_position(WALLET, 'ADA', 100.0, 0.5)
    closing = db.add_signal('closing')
    closing['master_trade_id'] = 'd' * 32
    row = db.add_position(user_id=UID, signal_id=closing['id'])
    loop = htl.HostedTradingLoop(FakePool(db, yields=True))
    await loop._entry_lock.acquire()                           # another customer is being entered
    await loop.poll_and_execute()
    await until(lambda: loop._entry_lock._waiters)
    db.add_master_close('d' * 32)
    db.add_job(row['id'], UID, 'd' * 32)
    make_signal(db)
    run = asyncio.ensure_future(loop.poll_and_execute())
    await until(lambda: db.job(row['id'])['status'] == 'done' and len(loop._entry_lock._waiters) == 2)
    row['status'] = 'closed'                                   # as the monitor records the closed trade
    loop._entry_lock.release()
    await run
    await settle(loop)
    await cycle(loop)
    assert [a[1] for a in venue.order_calls() if 'limit' in a[5] and not a[6]] == ['ADA', 'BNB']
    assert d['acknowledged']


async def test_a_cancelled_queued_hold_leaves_the_lock_free(db, venue, creds, notes, fast_sleep):
    d = setup(db, venue, creds)
    loop = htl.HostedTradingLoop(FakePool(db))
    await loop._entry_lock.acquire()
    await loop.poll_and_execute()
    await until(lambda: loop._entry_lock._waiters)
    [task] = running(loop)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    loop._entry_lock.release()
    assert not loop._entry_lock.locked() and not follower_guard.is_inflight(UID) and not d['acknowledged']
    assert not loop._hold_running


async def test_the_volume_cap_adds_up_with_four_at_once(db, venue, creds, notes, fast_sleep):
    holders(db, venue, creds, [31, 32, 33, 34], day_volume=60_000)         # 5 BNB for this offer
    await cycle(htl.HostedTradingLoop(FakePool(db, yields=True)))
    sizes = [float(r['quantity']) for r in db.positions.values()]
    assert sizes and sum(sizes) <= 5.0 and max(sizes) == 3.333


async def test_a_customer_stopped_while_waiting_for_a_place_is_not_entered(db, venue, creds, notes, fast_sleep):
    users = [21, 22, 23, 24, 25]
    holders(db, venue, creds, users)
    stuck = Stuck(venue, *users)
    loop = htl.HostedTradingLoop(FakePool(db))
    try:
        await loop.poll_and_execute()
        await until(lambda: len(stuck.waiting) == 4)
        [last] = [u for u in users if not entry_done(db, u)]
        db.users[last]['agent_active'] = False
    finally:
        stuck.release()
    await settle(loop)
    await cycle(loop)
    assert not entry_iocs(venue, 'BNB', last) and not entry_done(db, last)


async def test_a_stopping_loop_starts_no_further_hold_customer(db, venue, creds, notes, fast_sleep):
    users = [21, 22, 23, 24, 25]
    holders(db, venue, creds, users)
    stuck = Stuck(venue, *users)
    loop = htl.HostedTradingLoop(FakePool(db))
    try:
        await loop.poll_and_execute()
        await until(lambda: len(stuck.waiting) == 4)
        loop._stopping = True
    finally:
        stuck.release()
    await settle(loop)
    await cycle(loop)
    assert len(claimed_holds(db, users)) == 4
    assert len([r for r in db.positions.values() if r['status'] == 'open']) == 4     # the started ones finish


async def test_a_cancel_during_the_back_off_sleep_stops_new_hold_tasks(db, venue, creds, notes, monkeypatch):
    holders(db, venue, creds, [21])
    loop = htl.HostedTradingLoop(FakePool(db))
    calls = []

    async def down():
        calls.append(1)
        raise OSError('db down')
    monkeypatch.setattr(loop, 'poll_and_execute', down)
    run = asyncio.ensure_future(loop.run())
    await until(lambda: calls)
    await asyncio.sleep(0.05)
    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run
    assert loop._stopping


# ---------------------------------------------------------------- a statement that never answers (fix G1)
class HangPool:
    """The first statement holding `needle` never answers."""

    def __init__(self, db, needle):
        self.pool, self.needle, self.hung = FakePool(db, yields=True), needle, False

    def acquire(self):
        outer, real = self, self.pool.acquire()

        class Conn:
            async def __aenter__(self):
                conn = await real.__aenter__()

                class Wrapped:
                    def __getattr__(self, name):
                        f = getattr(conn, name)
                        if name not in ('fetch', 'fetchval', 'fetchrow', 'execute'):
                            return f

                        async def call(sql, *args):
                            if outer.needle in sql and not outer.hung:
                                outer.hung = True
                                await asyncio.Event().wait()
                            return await f(sql, *args)
                        return call
                return Wrapped()

            async def __aexit__(self, *exc):
                return await real.__aexit__(*exc)
        return Conn()


@pytest.mark.parametrize('needle,row_status', [('hle:promote', 'needs_recovery'), ('billing_cycle_start = $2', 'open'),
                                               ('hle:pending_holds', None)])
async def test_a_hung_statement_ends_and_later_holds_still_enter(needle, row_status, db, venue, creds, notes,
                                                                 fast_sleep, monkeypatch):
    monkeypatch.setattr(htl, 'DB_STEP_TIMEOUT_S', 0.3)
    monkeypatch.setattr(htl, 'HOLD_POLL_TIMEOUT_S', 0.3, raising=False)
    holders(db, venue, creds, [21])
    loop = htl.HostedTradingLoop(HangPool(db, needle))
    await asyncio.wait_for(cycle(loop), 5)
    if row_status:
        [row] = hold_rows(db, 21)
        assert row['status'] == row_status and len(bnb_orders(venue, 21)) == 1
    else:
        assert db.errors('HOLD_POLL_ERROR')
    holders(db, venue, creds, [40])
    await asyncio.wait_for(cycle(loop), 5)
    assert entry_iocs(venue, 'BNB', 40) and not loop._hold_running


async def test_a_hung_error_log_does_not_hang_the_entry(db, venue, creds, notes, fast_sleep, monkeypatch):
    monkeypatch.setattr(htl, 'DB_STEP_TIMEOUT_S', 0.3)
    setup(db, venue, creds)
    venue.script('query_user_abstraction_state', lambda *a: 'portfolioMargin')     # refused: an error row is written
    loop = htl.HostedTradingLoop(HangPool(db, 'INSERT INTO error_logs'))
    await asyncio.wait_for(cycle(loop), 5)
    assert not loop._hold_running


async def test_a_place_held_over_ten_minutes_is_alarmed_hourly_and_never_cancelled(db, venue, creds, notes,
                                                                                  fast_sleep, monkeypatch):
    users = [21, 22, 23, 24]
    holders(db, venue, creds, users)
    stuck = Stuck(venue, *users)
    loop = htl.HostedTradingLoop(FakePool(db))
    now = [htl._mono()]
    monkeypatch.setattr(htl, '_mono', lambda: now[0])
    try:
        await loop.poll_and_execute()
        await until(lambda: len(stuck.waiting) == 4)
        now[0] += 599
        await loop.poll_and_execute()
        assert not db.errors('HOLD_ENTRY_STUCK')
        now[0] += 2
        await loop.poll_and_execute()
        await loop.poll_and_execute()
        await until(lambda: len(db.errors('HOLD_ENTRY_STUCK')) == 4)
        assert sorted(e['context']['user_id'] for e in db.errors('HOLD_ENTRY_STUCK')) == users
        assert all('until a restart' in e['error_message'] for e in db.errors('HOLD_ENTRY_STUCK'))
        await until(lambda: len(mails(notes, 'HOLD_ENTRY_STUCK (HL)')) == 4)
        assert len(running(loop)) == 4 and not any(t.done() for t in running(loop))
        now[0] += 3601
        await loop.poll_and_execute()
        await until(lambda: len(db.errors('HOLD_ENTRY_STUCK')) == 8)
    finally:
        stuck.release()
    await settle(loop)


# ---------------------------------------------------------------- pacing per plan (fix G6)
async def test_paced_holds_never_raise_or_silence_adas_alarm(db, venue, creds, notes, monkeypatch):
    loop = htl.HostedTradingLoop(FakePool(db))
    now = [1000.0]
    monkeypatch.setattr(htl, '_mono', lambda: now[0])

    async def paced(plan, seconds):
        for _ in range(int(seconds / 30) + 1):
            await loop._report_paced(plan)
            now[0] += 30
    await paced(htl.HOLD_PLAN, 240)
    assert mails(notes, 'HOLD_PACED_BY_WEIGHT (HL)') and not mails(notes, 'ENTRY_PACED_BY_WEIGHT (HL)')
    assert 'above 760' in db.errors('HOLD_PACED_BY_WEIGHT')[0]['error_message']
    await paced(htl.T1_PLAN, 240)
    assert mails(notes, 'ENTRY_PACED_BY_WEIGHT (HL)')
    assert 'above 960' in db.errors('ENTRY_PACED_BY_WEIGHT')[0]['error_message']


# ---------------------------------------------------------------- alarms (fix F4)
def mails(notes, title):
    return [t for t, _, _ in notes if t == title]


def drop_bnb(venue):
    venue.meta['universe'] = [u for u in venue.meta['universe'] if u['name'] != 'BNB']


async def test_bnb_missing_from_the_metadata_at_the_poll_is_alarmed_once_an_hour(db, venue, creds, notes,
                                                                                 fast_sleep):
    d = setup(db, venue, creds)
    drop_bnb(venue)
    loop = await poll(db)
    await cycle(loop)
    assert len(db.errors('HOLD_MARKET_MISSING')) == 1 and len(mails(notes, 'HOLD_MARKET_MISSING (HL)')) == 1
    assert not d['acknowledged'] and venue.order_calls() == []


async def test_bnb_missing_from_the_metadata_at_the_claim_is_alarmed(db, venue, creds, notes, fast_sleep,
                                                                     monkeypatch):
    d = setup(db, venue, creds)
    real = htl.HostedTradingLoop._refused_before_claim

    async def lose(self, *a, **k):
        self.asset_meta.pop('BNB', None)
        return await real(self, *a, **k)
    monkeypatch.setattr(htl.HostedTradingLoop, '_refused_before_claim', lose)
    await poll(db)
    assert db.errors('HOLD_MARKET_MISSING') and mails(notes, 'HOLD_MARKET_MISSING (HL)')
    assert not d['acknowledged'] and venue.order_calls() == []


async def test_a_hold_on_an_account_without_equity_is_refused_and_reported(db, venue, creds, notes, fast_sleep):
    d = setup(db, venue, creds)
    venue.acct(WALLET)['equity'] = 0.0
    await poll(db)
    assert db.errors('HOLD_NO_EQUITY') and mails(notes, 'HOLD_NO_EQUITY (HL)')
    assert d['acknowledged'] and venue.order_calls() == []


# ---------------------------------------------------------------- rules a test must hold (fix F5)
def leverage_calls(venue):
    return [a[1:] for t, n, a in venue.calls if n == 'update_leverage']


async def test_a_12_percent_stop_sets_4x_cross(db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    add_bnb(venue, 600.0)
    offer(db, UID, MTID, now_ms(), 600.0, 528.0, 0.02, 1.0)
    await poll(db)
    assert leverage_calls(venue) == [(4, 'BNB', True)]


async def test_ada_sets_cross_leverage(db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    make_signal(db)
    await poll(db)
    assert leverage_calls(venue) == [(5, 'ADA', True)]


async def test_a_low_withdrawable_limits_the_hold(db, venue, creds, notes, fast_sleep):
    setup(db, venue, creds)
    venue.script('user_state', lambda address, *a: dict(venue._default_user_state(address), withdrawable='100'))
    await poll(db)
    assert_hold_open(db, venue, 0.633)                     # 0.95 x 100 x 4x / 600


async def test_a_partly_filled_hold_gets_a_stop_of_the_filled_size(db, venue, creds, notes, fast_sleep):
    setup(db, venue, creds)
    venue.ioc_fill_cap = 1.0
    await poll(db)
    assert_hold_open(db, venue, 1.0)
    assert float(bnb_orders(venue)[0]['sz']) == 1.0


async def test_a_leader_close_between_the_claim_and_the_pre_row_sends_no_order(db, venue, creds, notes,
                                                                              fast_sleep):
    d = setup(db, venue, creds)

    def close(when, kind, sql):
        if when == 'after' and 'hle:ack_hold' in sql and MTID not in db.master_closes:
            db.add_master_close(MTID, symbol='BNB/USDT', reason='leader_exit')
    db.hook = close
    await poll(db)
    assert d['acknowledged'] and venue.order_calls() == [] and hold_rows(db) == []
    assert db.errors('ENTRY_MASTER_ALREADY_CLOSED')


async def test_a_hold_starts_the_billing_cycle(db, venue, creds, notes, fast_sleep):
    setup(db, venue, creds)
    await poll(db)
    assert db.users[UID]['billing_cycle_start'] is not None


@pytest.mark.parametrize('used,entered', [(700, True), (790, False)])
async def test_a_hold_leaves_hl_weight_for_ada(used, entered, db, venue, creds, notes, fast_sleep):
    d = setup(db, venue, creds)
    loop = htl.HostedTradingLoop(FakePool(db))
    hl_rate.charge(used - hl_rate.window()[0], 'trading')
    await cycle(loop)
    assert d['acknowledged'] is entered


@pytest.mark.parametrize('ada_stop,outcome', [(0.45, 'full'), (0.285, 'cut'), (0.2, 'refused')])
async def test_adas_recorded_stop_reaches_the_holds_two_stop_check(ada_stop, outcome, db, venue, creds, notes,
                                                                   fast_sleep):
    setup(db, venue, creds)
    venue.set_position(WALLET, 'ADA', 40000.0, 0.5)
    sl = venue.add_order(WALLET, 'ADA', 'A', 40000.0, ada_stop, 'Stop Market')
    db.add_position(user_id=UID, quantity=40000.0, sl_order_id=str(sl), target_sl=ada_stop)
    await poll(db)
    size = venue.szi(WALLET, 'BNB')
    if outcome == 'full':
        assert size == 3.333
    elif outcome == 'cut':
        assert 0 < size < 3.0
    else:
        assert size == 0 and db.errors('HOLD_MARGIN_STRESS') and mails(notes, 'HOLD_MARGIN_STRESS (HL)')


async def test_a_wallet_changed_after_the_hold_poll_enters_nothing_then_all_afresh(db, venue, creds, notes,
                                                                                   fast_sleep, monkeypatch):
    d = setup(db, venue, creds)
    new = '0x' + 'cd' * 20
    real = htl.HostedTradingLoop._claim_delivery

    async def claim(self, *a):
        out = await real(self, *a)
        db.users[UID]['hl_wallet_address'] = new           # setup saved a new wallet after the poll's read
        return out
    monkeypatch.setattr(htl.HostedTradingLoop, '_claim_delivery', claim)
    await poll(db)
    assert venue.order_calls() == [] and hold_rows(db) == [] and not d['acknowledged']
    await poll(db)
    assert {a[0] for a in venue.order_calls()} == {new} and d['acknowledged']
