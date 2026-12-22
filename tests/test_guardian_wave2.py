"""
HL follower guardian, parity wave 2 (spec 2026-12-22 full parity, section 4) and three wave 1 review findings.
"""
import asyncio
import threading
import types
from datetime import timedelta

import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.test_position_guardian import WALLET, _Stop, bracket, db, g, mutations, open_row, run_pass  # noqa: F401

import follower_guard
import hl_orders
import hl_rate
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
        release.wait(20)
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
    for _ in range(800):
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


# ---------------------------------------------------------------- B: cadence and budget (spec 2.1)
def rowed(g, db, venue, creds, n):
    """n users (ids from 7), each with a bracketed ADA long and its 'open' row. -> {wallet: user_id}."""
    wallets = {}
    for uid in range(7, 7 + n):
        if uid != 7:
            db.add_user(uid, encrypt=creds)
        wallet = '0x' + '%040x' % uid
        sl = venue.add_order(wallet, 'ADA', 'A', 4000, 0.45, 'Stop Market')
        tp = venue.add_order(wallet, 'ADA', 'A', 4000, 0.55, 'Take Profit Limit')
        venue.set_position(wallet, 'ADA', 4000.0, 0.5)
        db.add_position(user_id=uid, status='open', sl_order_id=str(sl), tp_order_id=str(tp), quantity=4000.0,
                        entry_order_id='900', target_sl=0.45, target_tp=0.55, side='BUY',
                        opened_at=g.world.t - timedelta(minutes=10))
        wallets[wallet] = uid
    return wallets


def metered(g, monkeypatch):
    """hl_rate's window and its waits run on the World's clock."""
    monkeypatch.setattr(hl_rate, '_clock', lambda: g.world.mono)
    monkeypatch.setattr(hl_rate, 'asyncio', types.SimpleNamespace(sleep=g.world.sleep))


async def ticks(g, venue, n):
    """The pass loop for n ticks: [(seconds since the start, wallet)] of every book read."""
    t0, reads, done = g.world.mono, [], []
    real = g._pass

    async def counted(*a, **k):
        out = await real(*a, **k)
        done.append(1)
        return out
    g._pass = counted
    venue.script('frontend_open_orders', lambda wallet: reads.append((g.world.mono - t0, wallet)) or NotImplemented)

    def stop():
        if len(done) >= n:                                  # the first sleep after the nth pass
            raise _Stop()
    g.world.on_sleep.append(stop)
    with pytest.raises(_Stop):
        await g._pass_loop()
    g.world.on_sleep.remove(stop)
    g._pass = real
    return reads


async def test_an_sl_removed_right_after_a_tick_is_wanted_within_120s(g, db, venue, monkeypatch):
    monkeypatch.setenv('GUARDIAN_MODE', 'enforce')
    sl, tp = bracket(venue)
    open_row(g, db, sl_order_id=str(sl), tp_order_id=str(tp))
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    t0, placed = g.world.mono, []
    venue.script('order', lambda *a: placed.append(g.world.mono - t0) or NotImplemented)

    def remove():
        venue.external_cancel(WALLET, sl)
        g.world.on_sleep.remove(remove)
    g.world.on_sleep.append(remove)
    await ticks(g, venue, 2)
    assert placed and placed[0] <= 120.0


async def test_open_rows_every_tick_everyone_every_second_tick(g, db, venue, creds, monkeypatch):
    db.add_user(8, encrypt=creds)                                            # active, no row
    sl, tp = bracket(venue)
    open_row(g, db, sl_order_id=str(sl), tp_order_id=str(tp))
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    other = '0x' + '%040x' % 8
    screened = []
    venue.script('user_state', lambda wallet: screened.append(wallet) or NotImplemented)
    reads = await ticks(g, venue, 4)
    assert [w for _, w in reads] == [WALLET] * 4
    assert screened.count(other) == 2                                        # ticks 1 and 3 only
    assert screened.count(WALLET) == 4                                       # the book only: no screen before it


async def test_a_signal_defers_the_pass_until_its_window_ends_not_a_further_interval(g, db, venue, monkeypatch):
    db.add_signal('sig-new', created_at=g.world.t)
    sl, tp = bracket(venue)
    open_row(g, db, sl_order_id=str(sl), tp_order_id=str(tp))
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    reads = await ticks(g, venue, 1)
    assert 180.0 <= reads[0][0] <= 182.0


async def test_at_most_one_deferral_in_a_row(g, db, venue):
    sl, tp = bracket(venue)
    open_row(g, db, sl_order_id=str(sl), tp_order_id=str(tp))
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)

    t0 = g.world.mono

    def signal_again():
        if g.world.mono - t0 > 2000:                          # deferred for ever
            raise _Stop()
        db.add_signal('sig-%d' % len(db.signals), created_at=g.world.t)
    signal_again()
    g.world.on_sleep.append(signal_again)                    # a fresh signal before every sleep ends
    reads = await ticks(g, venue, 2)
    assert len(reads) == 2 and reads[0][0] < 200.0 and reads[1][0] < 520.0


@pytest.mark.parametrize('n', [2, 26, 40, 60])
async def test_budget_at_n_rowed_users_nobody_starves(n, g, db, venue, creds, monkeypatch):
    wallets = rowed(g, db, venue, creds, n)
    metered(g, monkeypatch)
    await g._ensure_info(lane=True)                          # the one-off 40 weight of the first tick ever
    g.world.advance(60)
    reads = await ticks(g, venue, 8)
    assert {w for _, w in reads} == set(wallets)
    gaps = {w: [t for t, x in reads if x == w] for w in wallets}
    worst = max(b - a for ts in gaps.values() for a, b in zip(ts, ts[1:]))
    assert worst <= {2: 120, 26: 240, 40: 360, 60: 480}[n]
    assert bool(db.errors('GUARDIAN_BUDGET')) == (n > 26)
    if n <= 26:
        first = [w for t, w in reads if t <= 120]
        assert set(first) == set(wallets)                    # one tick holds them all


# ---------------------------------------------------------------- C: alarms and stale plans (spec 2.2)
@pytest.mark.parametrize('qty,level,code', [(1000, 0.45, 'short'), (4000, 0.44, 'moved'), (0, 0.45, 'missing')])
async def test_shadow_raises_a_critical_alarm_for_a_missing_short_or_moved_sl(qty, level, code, g, db, venue, notes):
    tp = venue.add_order(WALLET, 'ADA', 'A', 4000, 0.55, 'Take Profit Limit')
    sl = venue.add_order(WALLET, 'ADA', 'A', qty, level, 'Stop Market') if qty else 111
    open_row(g, db, sl_order_id=str(sl), tp_order_id=str(tp))
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    await run_pass(g, dry=True)
    assert mutations(venue) == [] and len(critical(notes, 'GUARDIAN_SHADOW_SL_MISSING')) == 1
    [alarm] = db.errors('GUARDIAN_SHADOW_SL_MISSING')
    assert alarm['context']['codes'] == str([code])


def closed_after(venue, reads):
    """The position is there for `reads` user_state answers, then gone."""
    left = [reads]

    def fn(address):
        left[0] -= 1
        return NotImplemented if left[0] >= 0 else {'assetPositions': [], 'marginSummary': {'accountValue': '1'}}
    venue.script('user_state', fn)


def no_legs(g, db, venue):
    row = open_row(g, db, sl_order_id=None, tp_order_id=None)
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    return row


@pytest.mark.parametrize('reads', [1, 2])                    # gone before the SL / between the SL and the TP
async def test_a_position_that_closes_before_a_placement_gets_no_order(reads, g, db, venue):
    no_legs(g, db, venue)
    closed_after(venue, reads)
    await run_pass(g)
    assert [a[5]['trigger']['tpsl'] for a in venue.order_calls()] == ['sl'][:reads - 1]


async def test_a_position_now_on_the_other_side_gets_no_order(g, db, venue):
    no_legs(g, db, venue)
    other = {'assetPositions': [{'position': {'coin': 'ADA', 'szi': '-4000', 'entryPx': '0.5'}}]}
    seen = []
    venue.script('user_state', lambda a: seen.append(1) or (other if len(seen) > 1 else NotImplemented))
    await run_pass(g)
    assert venue.order_calls() == []


@pytest.mark.parametrize('answer', [
    ConnectionError('down'), {'error': 'unexpected'}, {'assetPositions': [None]}, {'assetPositions': ['x']},
    {'assetPositions': [{}]}, {'assetPositions': [{'position': None}]},
    {'assetPositions': [{'position': {'szi': 'n/a'}}]}, {'assetPositions': [{'position': {'szi': '4000'}}]},
    {'assetPositions': [{'position': {'coin': 'ADA'}}]},
    {'assetPositions': [{'position': {'coin': 'ADA', 'szi': 'nan'}}]}])
async def test_an_unreadable_position_still_gets_its_sl_but_no_tp(answer, g, db, venue):
    no_legs(g, db, venue)
    seen = []
    venue.script('user_state', lambda a: seen.append(1) or (answer if len(seen) > 1 else NotImplemented))
    await run_pass(g)
    assert [a[5]['trigger']['tpsl'] for a in venue.order_calls()] == ['sl']
    assert not db.errors('GUARDIAN_TP_PLACE_FAILED')


async def test_an_unreadable_position_still_gets_the_blind_stop(g, db, venue):
    blind(g, db, venue)
    seen = []
    venue.script('user_state', lambda a: seen.append(1) or (ConnectionError('x') if len(seen) > 1
                                                            else NotImplemented))
    await g._recovery_lane('enforce')
    assert len(stop_orders(venue)) == 1


@pytest.mark.parametrize('mode', ['off', 'enforce'])
async def test_a_failed_leg_cancel_on_a_flat_recovery_row_is_critical(mode, g, db, venue, notes):
    sl, tp = bracket(venue)
    row = open_row(g, db, status='needs_recovery', sl_order_id=str(sl), tp_order_id=str(tp))
    venue.script('cancel', lambda *a: ConnectionError('reset'))
    for _ in range(3):
        await g._recovery_lane(mode)
        g.world.advance(250)
    assert db.positions[row['id']]['status'] == 'needs_recovery'
    assert critical(notes, 'GUARDIAN_RECOVERY_CANCEL_FAILED')


def aged(g, db, hours, **kw):
    return open_row(g, db, opened_at=g.world.t - timedelta(hours=hours), **kw)


async def test_an_open_row_past_the_max_hold_is_alarmed_once_a_day_also_across_a_restart(g, db, venue, notes):
    row = aged(g, db, 171)
    for _ in range(3):
        await g._lane_tick('off')
        g.world.advance(4000)
    restarted = pg.HLPositionGuardian(g.db_pool)
    fake_hl.World(restarted, db, venue, start=g.world.t)
    await restarted._lane_tick('off')
    [alarm] = db.errors('GUARDIAN_T1_ROW_PAST_MAX_HOLD')
    assert alarm['context']['row'] == str(row['id']) and len(critical(notes, 'GUARDIAN_T1_ROW_PAST_MAX_HOLD')) == 1
    restarted.world = None
    g.world.advance(86400)
    await g._lane_tick('off')
    assert len(db.errors('GUARDIAN_T1_ROW_PAST_MAX_HOLD')) == 2
    assert venue.calls == []                                 # alarm only: no Hyperliquid call at all
    restarted._pool.shutdown(wait=False)


async def test_a_young_row_and_a_row_the_master_closed_are_not_past_the_max_hold(g, db):
    aged(g, db, 169)
    mid = 'c' * 32
    signal = db.add_signal('sig-closed')
    signal['master_trade_id'] = mid
    db.master_closes = {mid: {}}
    aged(g, db, 200, signal_id=signal['id'])
    aged(g, db, 200, status='closed')
    await g._lane_tick('off')
    assert not db.errors('GUARDIAN_T1_ROW_PAST_MAX_HOLD')
