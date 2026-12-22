"""
HL follower guardian, parity wave 2 (spec 2026-12-22 full parity, section 4) and three wave 1 review findings.
"""
import asyncio
import threading
from datetime import timedelta

import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.test_position_guardian import WALLET, _Stop, bracket, db, g, mutations, open_row, run_pass  # noqa: F401

import follower_guard
import hl_orders
import order_utils
import position_guardian as pg


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    follower_guard._inflight.clear()
    monkeypatch.setattr(order_utils, '_thread_sleep', lambda s: None)
    yield
    follower_guard._inflight.clear()


def critical(notes, code):
    return [t for t, lvl, _ in notes if t == code + ' (HL)' and lvl == 'error']


def sells(venue):
    return [a for a in venue.order_calls() if 'limit' in a[5]]


def stop_orders(venue):
    return [a for a in venue.order_calls() if 'trigger' in a[5] and a[5]['trigger']['tpsl'] == 'sl']


def add_job(db, row, status='pending', last_error='TP cancel failed', age_s=0):
    db.close_jobs = {row['id']: {'position_id': row['id'], 'user_id': row['user_id'], 'status': status,
                                 'last_error': last_error, 'pending_cloid': None,
                                 'updated_at': db.now() - timedelta(seconds=age_s)}}


def before_the_sale(g, monkeypatch, fn):
    """Run `fn` once the Exchange is built: after the guardian's last busy check, before it sells."""
    real, done = g._exchange, []

    async def wrapped(*a, **k):
        ex = await real(*a, **k)
        if not done:
            done.append(fn())
        return ex
    monkeypatch.setattr(g, '_exchange', wrapped)


def fills_down(venue):
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))


# ---------------------------------------------------------------- A1: shadow, fills unreadable
async def test_shadow_raises_a_critical_alarm_when_the_fills_are_unreadable_and_no_stop_covers(g, db, venue, notes):
    sl, tp = bracket(venue)
    venue.external_cancel(WALLET, sl)
    open_row(g, db, sl_order_id=str(sl), tp_order_id=str(tp))
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    fills_down(venue)
    await run_pass(g, dry=True)
    await run_pass(g, dry=True)
    assert mutations(venue) == []
    assert db.errors('GUARDIAN_WOULD_PLACE_SL')
    assert len(critical(notes, 'GUARDIAN_SHADOW_SL_MISSING')) == 1


# ---------------------------------------------------------------- A2: the sale holds the user's in-flight token
def closing(g, db, venue, **kw):
    """Long 4000 with no stop and the mark past the SL level: the next round sells."""
    row = open_row(g, db, sl_order_id=None, tp_order_id=None, **kw)
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    venue.mids['ADA'] = venue.marks['ADA'] = 0.40
    return row


async def test_the_guardians_sale_holds_the_users_token_and_releases_it(g, db, venue):
    closing(g, db, venue)
    held = []
    venue.script('order', lambda *a: held.append(follower_guard.is_inflight(7)) or NotImplemented)
    await run_pass(g)
    assert held == [True] and venue.szi(WALLET, 'ADA') == 0.0
    assert not follower_guard.is_inflight(7)


@pytest.mark.parametrize('path', ['pass', 'lane'])
async def test_a_token_taken_before_the_sale_means_nothing_is_sold_and_the_next_round_sells(path, g, db, venue,
                                                                                               monkeypatch):
    closing(g, db, venue, **({'status': 'needs_recovery'} if path == 'lane' else {}))
    theirs = []
    before_the_sale(g, monkeypatch, lambda: theirs.append(follower_guard.mark(7)))

    async def round_():
        await (g._recovery_lane('off') if path == 'lane' else run_pass(g))
    await round_()
    assert sells(venue) == [] and venue.szi(WALLET, 'ADA') == 4000.0
    assert follower_guard.is_inflight(7)                           # their token is still there
    follower_guard.clear(7, theirs[0])
    await round_()
    assert len(sells(venue)) == 1 and venue.szi(WALLET, 'ADA') == 0.0


async def test_a_close_job_that_ran_before_the_token_was_taken_stops_the_sale(g, db, venue, monkeypatch):
    row = closing(g, db, venue)
    before_the_sale(g, monkeypatch, lambda: add_job(db, row, status='done', last_error=None))
    await run_pass(g)
    assert sells(venue) == [] and not follower_guard.is_inflight(7)


async def test_a_cancelled_guardian_keeps_the_token_until_its_order_thread_is_done(g, db, venue):
    """The lane's stall timeout cuts the await off; the order still runs in its thread."""
    closing(g, db, venue)
    sent, release = threading.Event(), threading.Event()

    def slow(*a):
        sent.set()
        release.wait(5)
        return NotImplemented
    venue.script('order', slow)
    task = asyncio.ensure_future(run_pass(g))
    while not sent.is_set():
        await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert follower_guard.is_inflight(7)
    release.set()
    for _ in range(200):
        if not follower_guard.is_inflight(7):
            break
        await asyncio.sleep(0.01)
    assert not follower_guard.is_inflight(7) and venue.szi(WALLET, 'ADA') == 0.0


# ---------------------------------------------------------------- A3: a rejected blind stop counts as absent
def blind(g, db, venue):
    """needs_recovery row, our SL gone and the fills unreadable: the lane places the one blind stop."""
    tp = venue.add_order(WALLET, 'ADA', 'A', 4000, 0.55, 'Take Profit Limit')
    row = open_row(g, db, status='needs_recovery', sl_order_id=None, tp_order_id=str(tp))
    venue.set_position(WALLET, 'ADA', 5000.0, 0.5)
    fills_down(venue)
    return row


def refuse_first_stop(venue, status):
    """HL answers the first SL with an error and keeps the order under `status`."""
    def fn(account, coin, is_buy, sz, px, order_type, reduce_only=False):
        venue._record(venue.next_oid(), account, coin, is_buy, sz, sz, px, status, venue._sending[0])
        return fake_hl.err_status('Order must have minimum value of $10')
    venue.script('order', fn, times=1)


@pytest.mark.parametrize('status', ['rejected', 'minTradeNtlRejected'])
async def test_a_rejected_blind_stop_is_followed_by_a_new_one_under_a_new_cloid(status, g, db, venue):
    blind(g, db, venue)
    refuse_first_stop(venue, status)
    await g._recovery_lane('enforce')
    assert len(stop_orders(venue)) == 1                      # never re-sent under the same client order id
    g.world.advance(pg.LANE_S)
    await g._recovery_lane('enforce')
    g.world.advance(pg.LANE_S)
    await g._recovery_lane('enforce')                        # now it rests: nothing more
    assert len(stop_orders(venue)) == 2
    cloids = [c for c, rec in venue.cloid_orders.items() if rec['status'] in (status, 'open') and
              hl_orders.parse_cloid(c).leg == hl_orders.Leg.SL]
    assert len(set(cloids)) == 2


@pytest.mark.parametrize('status', ['canceled', 'filled', 'reduceOnlyCanceled'])
async def test_a_blind_stop_that_was_not_rejected_is_never_replaced(status, g, db, venue):
    blind(g, db, venue)
    refuse_first_stop(venue, status)
    await g._recovery_lane('enforce')
    g.world.advance(pg.LANE_S)
    await g._recovery_lane('enforce')
    assert len(stop_orders(venue)) == 1 and db.errors('GUARDIAN_SL_UNPROVEN_LIMIT')


async def test_a_blind_stop_with_an_unreadable_status_is_never_replaced(g, db, venue):
    blind(g, db, venue)
    refuse_first_stop(venue, 'rejected')
    await g._recovery_lane('enforce')
    venue.script('query_order_by_cloid', lambda *a: ConnectionError('down'))
    g.world.advance(pg.LANE_S)
    await g._recovery_lane('enforce')
    assert len(stop_orders(venue)) == 1


async def test_blind_stops_that_keep_being_rejected_stop_after_a_bound(g, db, venue):
    blind(g, db, venue)
    for _ in range(12):
        refuse_first_stop(venue, 'rejected')
    for _ in range(9):
        await g._recovery_lane('enforce')
        g.world.advance(pg.LANE_S)
    assert len(stop_orders(venue)) == pg.BLIND_SL_TRIES
    assert db.errors('GUARDIAN_SL_UNPROVEN_LIMIT')


# ---------------------------------------------------------------- A4: no TP beside a waiting CLOSE job
async def test_no_tp_is_placed_beside_a_waiting_close_job_while_the_sl_rests(g, db, venue):
    sl, tp = bracket(venue)
    venue.external_cancel(WALLET, tp)
    row = open_row(g, db, sl_order_id=str(sl), tp_order_id=str(tp))
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    add_job(db, row)
    await run_pass(g)
    assert venue.calls and mutations(venue) == []
    db.close_jobs = {}
    await run_pass(g)
    assert [a[5] for a in venue.order_calls()] == [order_utils.tp_order_type(0.55)]
