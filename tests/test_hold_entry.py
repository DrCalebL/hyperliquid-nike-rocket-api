"""
Wave 3 T7: the BNB hold goes through the same entry pipeline as ADA: its own claim, size, stop and no TP; ADA and a
hold may stand side by side; a hold problem never stops ADA.
"""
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


async def poll(db):
    loop = htl.HostedTradingLoop(FakePool(db))
    await loop.poll_and_execute()
    return loop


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


async def test_a_claimed_ada_user_gets_the_hold_next_cycle_beside_ada(db, venue, creds, notes, fast_sleep):
    setup(db, venue, creds)
    make_signal(db)
    loop = await poll(db)
    assert entry_iocs(venue, 'ADA') and not entry_iocs(venue)
    await loop.poll_and_execute()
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
    await loop.poll_and_execute()
    assert len(db.errors('HOLD_NOT_EFFECTIVE')) == 1 and not d['acknowledged']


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
        await loop.poll_and_execute()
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
                await loop.poll_and_execute()
            except Kill:
                pass
        follower_guard._inflight.clear()
        await htl.HostedTradingLoop(FakePool(d)).poll_and_execute()           # the restarted process
        covered = [r for r in hold_rows(d) if r['status'] in ('open', 'needs_recovery')]
        assert len(entry_iocs(v)) <= 1, (n, points[n])
        assert len(covered) <= 1 and (not v.szi(WALLET, 'BNB') or covered), (n, points[n])
        assert not [r for r in covered if r['status'] == 'open' and not bnb_orders(v)], (n, points[n])
        if beside_ada:
            assert v.szi(WALLET, 'ADA') == 4000.0 and len(v.orders(WALLET, 'ADA')) == 2, (n, points[n])
