"""
Parity 1.13 (ATTACK 2): a row ends when OUR share is closed, even while the customer still holds the coin.

The proof is only the fills of our own orders (the row's SL / TP ids, or a client order id naming the row). The
guardian protects row quantity - close_fill_qty - proven leg fills and never more; nothing left = it does nothing.
"""
import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_close import CloseDB
from tests.fakes.fake_hl import creds, fast_sleep, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_pool import FakePool
from tests.test_entry_kill_recovery import WALLET, exchange_calls, guardian, tick
from tests.test_master_close import clog, loop, ro_guard  # noqa: F401
from tests.test_position_monitor import MonitorDB, utc_of

import follower_guard
import hl_orders
import hosted_trading_loop as htl
import order_utils
import position_monitor as pm

MODES = ('shadow', 'enforce')
OURS, THEIRS = 1000.0, 500.0


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    follower_guard._inflight.clear()
    monkeypatch.setattr(order_utils, '_thread_sleep', lambda s: None)
    yield
    follower_guard._inflight.clear()


class ShareDB(MonitorDB):
    """MonitorDB and the close statements' own undo helper share a name: serve both."""

    def _undoable(self, *args):
        (MonitorDB if len(args) == 1 else CloseDB)._undoable(self, *args)


@pytest.fixture
def db(venue):
    d = ShareDB()
    d.clock = utc_of(venue.now_ms)
    return d


@pytest.fixture
def notes(monkeypatch):
    sent = []

    async def _notify(title, details, level='warning'):
        sent.append(title)
        return True
    for module in (pm, htl, order_utils):
        monkeypatch.setattr(module, 'notify_admin', _notify)
    import position_guardian as pg
    monkeypatch.setattr(pg, 'notify_admin', _notify)
    return sent


@pytest.fixture
def make(db, creds, notes, fast_sleep, monkeypatch):
    import os
    from cryptography.fernet import Fernet
    monkeypatch.setattr(pm, 'cipher', Fernet(os.environ['CREDENTIALS_ENCRYPTION_KEY'].encode()))
    db.add_user(7, encrypt=creds)
    clock = {'t': 1000.0}

    def _make():
        m = pm.PositionMonitor(FakePool(db))
        m._clock = lambda: clock['t']
        return m
    _make.clock = clock
    return _make


def world_of(db, venue):
    g, world = guardian(db, venue)
    venue.mids['ADA'] = venue.marks['ADA'] = 0.5
    return g, world


def arm(db, venue, extra=THEIRS, status='open', **kw):
    """Our ADA long of 1000 with SL 0.45 and TP 0.55 resting, plus `extra` units the customer bought themselves."""
    sl = venue.add_order(WALLET, 'ADA', 'A', OURS, 0.45, 'Stop Market')
    tp = venue.add_order(WALLET, 'ADA', 'A', OURS, 0.55, 'Take Profit Limit')
    fields = dict(user_id=7, signal_id=1, entry_order_id='500', sl_order_id=str(sl), tp_order_id=str(tp),
                  quantity=OURS, entry_fill_price=0.5, status=status, exit_hint=None, close_fill_qty=None,
                  entry_cloids=True, opened_at=utc_of(venue.now_ms - 600_000))
    fields.update(kw)
    row = db.add_position(**fields)
    venue.add_fill(WALLET, 'ADA', 'B', OURS, 0.5, 'Open Long', venue.now_ms - 600_000, 500, 0.0)
    if extra:
        venue.add_fill(WALLET, 'ADA', 'B', extra, 0.3, 'Open Long', venue.now_ms - 500_000, 800, OURS)
    venue.set_position(WALLET, 'ADA', OURS + extra, 0.43)
    return row, sl, tp


def reject_stop(a, c, b, sz, px, ot, ro):
    return fake_hl.err_status('rejected') if 'trigger' in ot and ot['trigger']['tpsl'] == 'sl' else NotImplemented


def sold(venue, oid, qty, px, pnl=17.0, cloid=None):
    """A reduce-only fill of order `oid` (HL's closedPnl is measured against the blended average entry)."""
    held = venue.szi(WALLET, 'ADA')
    venue.add_fill(WALLET, 'ADA', 'A', qty, px, 'Close Long', venue.now_ms - 1000, oid, held)
    venue.acct(WALLET)['fills'][-1]['closedPnl'] = str(pnl)
    venue._record(oid, WALLET, 'ADA', False, qty, 0.0, px, 'filled', cloid)
    venue.set_position(WALLET, 'ADA', held - qty, 0.43)
    for o in list(venue.orders(WALLET)):
        if o['oid'] == oid:
            left = float(o['sz']) - qty
            if left <= 0:
                venue.acct(WALLET)['orders'].remove(o)
            else:
                o['sz'] = str(left)


def close_filled(db, venue, row, qty=OURS, px=0.52):
    """Our CLOSE order: no id on the row, only its client order id names it."""
    oid = venue.next_oid()
    sold(venue, oid, qty, px, cloid=hl_orders.make_cloid(hl_orders.Leg.CLOSE, row['id'], 12345))
    db.positions[row['id']].update(close_fill_qty=qty, close_job_fill_qty=qty, exit_hint='TIME')


async def check(monitor, db, row):
    u = db.users[7]
    await monitor.check_position(dict(db.positions[row['id']], user_api_key=u['api_key'],
                                      hl_private_key_encrypted=u['hl_private_key_encrypted'],
                                      hl_wallet_address=u['hl_wallet_address']))


def resting(venue):
    return {o['oid']: float(o['sz']) for o in venue.orders(WALLET)}


def stops(venue):
    return sorted(float(o['sz']) for o in venue.orders(WALLET) if o['orderType'] == 'Stop Market')


# ---------------------------------------------------------------- the monitor records and ends the row
@pytest.mark.parametrize('mode', MODES)
@pytest.mark.parametrize('exit_', ['sl', 'tp', 'close'])
async def test_our_share_closed_is_recorded_once_and_their_units_are_left(exit_, mode, make, db, venue, monkeypatch):
    monkeypatch.setenv('GUARDIAN_MODE', mode)
    row, sl, tp = arm(db, venue)
    theirs = venue.add_order(WALLET, 'ADA', 'A', THEIRS, 0.40, 'Stop Market')
    venue._record(theirs, WALLET, 'ADA', False, THEIRS, THEIRS, 0.40, 'open', None)     # HL answers for every order
    if exit_ == 'sl':
        sold(venue, sl, OURS, 0.45)
    elif exit_ == 'tp':
        sold(venue, tp, OURS, 0.55)
    else:
        close_filled(db, venue, row)
    px, label = {'sl': (0.45, 'SL'), 'tp': (0.55, 'TP'), 'close': (0.52, 'TIME')}[exit_]
    g, world = world_of(db, venue)
    await tick(g, mode, full=True)                       # the guardian first: it must not act on their units
    assert exchange_calls(venue) == []
    m = make()
    await check(m, db, row)
    make.clock['t'] += 700
    await check(m, db, row)
    await tick(g, mode, full=True)
    [trade] = db.trades
    assert (trade['exit_price'], trade['position_size'], trade['exit_type']) == (pytest.approx(px), OURS, label)
    assert trade['profit_usd'] == pytest.approx((px - 0.5) * OURS)     # our entry, not the blended closedPnl
    assert db.positions[row['id']]['status'] == 'closed'
    assert resting(venue) == {theirs: THEIRS} and venue.szi(WALLET, 'ADA') == THEIRS
    assert [n for n, _ in exchange_calls(venue) if n == 'order'] == []
    async with FakePool(db).acquire() as conn:
        assert await conn.fetchrow(htl.SQL_ENTRY_BLOCKER, 7, 99, 'ADA') is None
    g._pool.shutdown(wait=False)


async def test_a_hand_sale_of_part_of_the_position_is_not_our_exit(make, db, venue):
    row, sl, tp = arm(db, venue)
    sold(venue, 4242, 700.0, 0.6)                        # their own order (HL knows it, no id of ours)
    sold(venue, 4243, 700.0, 0.6, cloid=hl_orders.make_cloid(hl_orders.Leg.CLOSE, row['id'] + 5, 1))   # another row
    m = make()
    await check(m, db, row)
    make.clock['t'] += 700
    await check(m, db, row)
    assert db.positions[row['id']]['status'] == 'open' and db.trades == []
    assert set(resting(venue)) == {sl, tp} and venue.szi(WALLET, 'ADA') == 100.0


async def test_an_untouched_row_costs_no_fill_reads_each_tick(make, db, venue):
    row, _, _ = arm(db, venue, extra=0)
    m = make()
    for _ in range(5):
        await check(m, db, row)
        make.clock['t'] += 60
    assert venue.names().count('user_fills_by_time') == 0


async def test_unreadable_fills_leave_the_share_row_alone_until_they_are_back(make, db, venue, notes):
    row, sl, tp = arm(db, venue)
    sold(venue, sl, OURS, 0.45)
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))
    m = make()
    await check(m, db, row)
    assert db.positions[row['id']]['status'] == 'open' and db.trades == [] and set(resting(venue)) == {tp}
    assert 'MONITOR_FILLS_UNREADABLE (HL)' in notes
    venue._scripts.clear()
    make.clock['t'] += 60
    await check(m, db, row)
    assert len(db.trades) == 1 and resting(venue) == {}


async def test_the_other_leg_must_be_gone_before_the_row_ends(make, db, venue):
    """A resting leg of ours would sell their units later: the row stays open until it is cancelled."""
    row, sl, tp = arm(db, venue)
    sold(venue, sl, OURS, 0.45)
    venue.script('cancel', lambda *a: ConnectionError('down'))
    m = make()
    await check(m, db, row)
    assert db.positions[row['id']]['status'] == 'open' and db.trades == []
    venue._scripts.clear()
    make.clock['t'] += 60
    await check(m, db, row)
    assert len(db.trades) == 1 and resting(venue) == {}


# ---------------------------------------------------------------- the guardian protects only our remainder
@pytest.mark.parametrize('mode', ['off', 'shadow', 'enforce'])
async def test_a_partly_filled_tp_leaves_the_right_remainder_protected(mode, db, venue, make):
    row, sl, tp = arm(db, venue)
    sold(venue, tp, 400.0, 0.55)
    g, world = world_of(db, venue)
    for _ in range(3):
        await tick(g, mode, full=True)
        world.advance(250)
    g._pool.shutdown(wait=False)
    assert venue.szi(WALLET, 'ADA') == 1100.0
    if mode != 'enforce':
        assert exchange_calls(venue) == []
        return
    assert stops(venue) == [600.0]
    assert sorted(float(o['sz']) for o in venue.orders(WALLET)) == [600.0, 600.0]
    assert db.positions[row['id']]['quantity'] == OURS and db.positions[row['id']]['status'] == 'open'


async def test_extra_units_do_not_stop_the_repair_of_our_stop_and_are_not_covered(db, venue, make):
    row, sl, tp = arm(db, venue)
    venue.external_cancel(WALLET, sl)
    g, world = world_of(db, venue)
    await tick(g, 'enforce', full=True)
    g._pool.shutdown(wait=False)
    assert stops(venue) == [OURS] and venue.szi(WALLET, 'ADA') == OURS + THEIRS


async def test_a_guardian_close_sells_only_our_remainder_even_in_pieces(db, venue, make):
    row, sl, tp = arm(db, venue)
    venue.external_cancel(WALLET, sl)
    venue.ioc_fill_cap = 400.0
    g, world = world_of(db, venue)
    venue.mids['ADA'] = venue.marks['ADA'] = 0.40         # beyond our stop: close instead of re-placing
    await tick(g, 'enforce', full=True)
    g._pool.shutdown(wait=False)
    assert venue.szi(WALLET, 'ADA') == THEIRS


@pytest.mark.parametrize('mode', ['off', 'shadow', 'enforce'])
async def test_nothing_left_of_ours_means_no_action_at_all(mode, db, venue, make):
    row, sl, tp = arm(db, venue)
    sold(venue, sl, OURS, 0.45)
    venue.external_cancel(WALLET, tp)
    venue.add_order(WALLET, 'ADA', 'A', THEIRS, 0.55, 'Take Profit Limit')
    g, world = world_of(db, venue)
    venue.mids['ADA'] = venue.marks['ADA'] = 0.40
    for _ in range(3):
        await tick(g, mode, full=True)
        world.advance(250)
    g._pool.shutdown(wait=False)
    assert exchange_calls(venue) == []


@pytest.mark.parametrize('extra', [0, THEIRS, -600.0])
@pytest.mark.parametrize('status', ['open', 'needs_recovery'])
@pytest.mark.parametrize('mode', ['off', 'shadow', 'enforce'])
async def test_unreadable_fills_without_proof_allow_a_stop_and_nothing_else(mode, status, extra, db, venue, make):
    """S1: a live size within the row's is no proof the units are ours. With a leg not resting: at most a
    reduce-only SL of the remainder; never a close, a TP or a cancel."""
    row, sl, tp = arm(db, venue, status=status)
    venue.set_position(WALLET, 'ADA', OURS + extra, 0.43)
    venue.external_cancel(WALLET, sl)
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))
    g, world = world_of(db, venue)
    world.advance(200)
    for _ in range(3):
        await tick(g, mode, full=True)
        world.advance(250)
    g._pool.shutdown(wait=False)
    orders = exchange_calls(venue)
    if status == 'open' and mode != 'enforce':
        assert orders == []                               # the full pass only logs outside enforce
    else:
        [(name, args)] = orders
        assert name == 'order' and args[5]['trigger']['tpsl'] == 'sl' and args[6] is True
        assert args[3] == min(OURS, OURS + extra)
    assert venue.szi(WALLET, 'ADA') == OURS + extra and tp in resting(venue)
    assert db.positions[row['id']]['status'] == status


@pytest.mark.parametrize('status', ['open', 'needs_recovery'])
async def test_unreadable_fills_never_place_a_stop_the_price_already_passed(status, db, venue, make):
    """It would fill at once, on units not proven ours."""
    row, sl, tp = arm(db, venue, status=status)
    venue.external_cancel(WALLET, sl)
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))
    g, world = world_of(db, venue)
    venue.mids['ADA'] = venue.marks['ADA'] = 0.40
    world.advance(200)
    await tick(g, 'enforce', full=True)
    g._pool.shutdown(wait=False)
    assert exchange_calls(venue) == [] and db.errors('GUARDIAN_SL_UNPROVEN_PAST_PRICE') != []


async def test_unreadable_fills_and_an_old_price_send_nothing_until_the_price_is_back(db, venue, make):
    row, sl, tp = arm(db, venue)
    g, world = world_of(db, venue)
    await tick(g, 'enforce', full=True)                    # caches the marks
    venue.external_cancel(WALLET, sl)
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))
    price = {'down': True}
    venue.script('meta_and_asset_ctxs', lambda *a: ConnectionError('down') if price['down'] else NotImplemented)
    world.advance(400)                                     # past MARKS_FRESH_S
    await tick(g, 'enforce', full=True)
    assert exchange_calls(venue) == [] and tp in resting(venue)
    price['down'] = False
    world.advance(250)
    await tick(g, 'enforce', full=True)
    g._pool.shutdown(wait=False)
    assert stops(venue) == [OURS]


async def test_both_legs_resting_in_full_prove_nothing_of_ours_filled(db, venue, make):
    row, sl, tp = arm(db, venue, status='needs_recovery')
    venue.set_position(WALLET, 'ADA', 400.0, 0.43)        # sold by hand: the legs did not move
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))
    g, world = world_of(db, venue)
    world.advance(200)
    await tick(g, 'shadow')
    g._pool.shutdown(wait=False)
    assert db.positions[row['id']]['status'] == 'open' and exchange_calls(venue) == []


@pytest.mark.parametrize('their_stop', [True, False])
async def test_our_oversized_stop_goes_only_once_a_right_sized_one_of_ours_is_placed(their_stop, db, venue, make):
    """S2: a customer's stop making the position count as covered must not get our only stop cancelled."""
    row, sl, tp = arm(db, venue)
    sold(venue, tp, 400.0, 0.55)
    theirs = venue.add_order(WALLET, 'ADA', 'A', 1100.0, 0.45, 'Stop Market') if their_stop else None
    venue.script('order', reject_stop)
    g, world = world_of(db, venue)
    await tick(g, 'enforce', full=True)
    g._pool.shutdown(wait=False)
    if their_stop:
        assert sl in resting(venue) and theirs in resting(venue)
    else:
        assert venue.szi(WALLET, 'ADA') == THEIRS         # no stop could be placed: our share is closed instead


async def test_unreadable_fills_do_not_leave_a_position_with_no_extra_units_naked(db, venue, make):
    row, sl, tp = arm(db, venue, extra=0)
    venue.external_cancel(WALLET, sl)
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))
    g, world = world_of(db, venue)
    await tick(g, 'enforce', full=True)
    g._pool.shutdown(wait=False)
    assert stops(venue) == [OURS]


@pytest.mark.parametrize('mode', ['off', 'shadow', 'enforce'])
async def test_a_recovery_row_whose_share_is_closed_is_handed_to_the_monitor(mode, db, venue, make):
    row, sl, tp = arm(db, venue, status='needs_recovery')
    sold(venue, sl, OURS, 0.45)
    g, world = world_of(db, venue)
    world.advance(200)
    await tick(g, mode)
    g._pool.shutdown(wait=False)
    assert exchange_calls(venue) == []
    assert (db.positions[row['id']]['status'], db.positions[row['id']]['quantity']) == ('open', OURS)
    await check(make(), db, row)
    assert len(db.trades) == 1 and venue.szi(WALLET, 'ADA') == THEIRS


# ---------------------------------------------------------------- the CLOSE job
async def test_a_close_after_a_partly_filled_stop_sells_only_what_is_ours(loop, db, venue, make):
    row, sl, tp = arm(db, venue, signal_id=1)
    sold(venue, sl, 400.0, 0.45)
    mid = '%032x' % 9
    db.add_master_close(mid)
    db.add_job(row['id'], 7, mid)
    await loop.process_close_jobs()
    assert venue.szi(WALLET, 'ADA') == THEIRS
    await loop.process_close_jobs()
    assert venue.szi(WALLET, 'ADA') == THEIRS and db.job(row['id'])['status'] == 'done' and resting(venue) == {}
    await check(make(), db, row)
    [trade] = db.trades
    assert (trade['position_size'], trade['exit_type']) == (OURS, 'TIME')


async def test_a_close_waits_when_our_fills_cannot_be_read(loop, db, venue, make):
    row, sl, tp = arm(db, venue)
    sold(venue, sl, 400.0, 0.45)
    mid = '%032x' % 9
    db.add_master_close(mid)
    db.add_job(row['id'], 7, mid)
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))
    await loop.process_close_jobs()
    assert venue.szi(WALLET, 'ADA') == 600.0 + THEIRS and db.job(row['id'])['status'] == 'pending'
    assert sl in resting(venue)
    assert [n for n, a in exchange_calls(venue) if n == 'order'] == []


# ---------------------------------------------------------------- the entry never puts their units on our row
@pytest.mark.parametrize('proven', [4000.0, 8000.0])
async def test_the_row_grows_past_the_bracket_only_by_what_our_own_entry_filled(proven, db, venue, creds, notes,
                                                                               fast_sleep, monkeypatch):
    from tests.test_entry_kill_recovery import make_signal, make_user
    entry_cloids, real = [], hl_orders.make_cloid

    def spy(leg, row_id, seq):
        made = real(leg, row_id, seq)
        if leg == hl_orders.Leg.ENTRY:
            entry_cloids.append(made)
        return made
    monkeypatch.setattr(htl.hl_orders, 'make_cloid', spy)

    def double(account, coin, is_buy, sz, px, otype, ro):
        if 'limit' in otype and not ro:
            venue.set_position(account, coin, 8000.0, px)
            venue._record(91, account, coin, is_buy, sz, 0.0, px, 'filled', entry_cloids[0])
            venue.add_fill(account, coin, 'B', proven, px, 'Open Long', venue.now_ms, 91, 0.0)
            return fake_hl.ok_status({'filled': {'totalSz': '4000', 'avgPx': str(px), 'oid': 91}})
        return NotImplemented
    venue.script('order', double, times=1)
    loop_ = htl.HostedTradingLoop(FakePool(db))
    assert await loop_.execute_trade(make_user(db, creds), make_signal(db)) is True
    [row] = db.positions.values()
    assert (row['status'], row['quantity']) == ('open', proven)
    assert db.errors('ENTRY_SIZE_MISMATCH')


async def test_a_rejected_blind_stop_is_tried_again_and_the_limit_counts_only_placed_ones(db, venue, make):
    row, sl, tp = arm(db, venue, status='needs_recovery')
    venue.external_cancel(WALLET, sl)
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))
    venue.script('order', reject_stop, times=9)                      # three whole ticks of rejections
    g, world = world_of(db, venue)
    world.advance(200)
    for _ in range(5):
        await tick(g, 'shadow')
        world.advance(250)
    g._pool.shutdown(wait=False)
    assert stops(venue) == [OURS]


# ================================================================ review fixes R1-R8 (last round of wave 1)
def theirs_fill(venue, side, qty, px, start, oid, ago_ms=1000):
    """A fill of the customer's own order (side 'B' / 'A'), `start` = the position before it (signed)."""
    venue.add_fill(WALLET, 'ADA', side, qty, px, 'x', venue.now_ms - ago_ms, oid, start)


def our_sells(venue):
    """Units our reduce-only orders sent to sell (market closes)."""
    return sum(a[3] for n, a in exchange_calls(venue) if n == 'order' and 'limit' in a[5])


def pending_row(db, venue):
    """A pre-row whose entry (cloid 1, oid 500, 1000 filled) is on HL, with no leg ever placed."""
    row, sl, tp = arm(db, venue, status='needs_recovery', entry_order_id='pending-entry', sl_order_id=None,
                      tp_order_id=None, extra=0)
    for oid in (sl, tp):
        venue.external_cancel(WALLET, oid)
    venue._record(500, WALLET, 'ADA', True, OURS, 0.0, 0.5, 'filled',
                  hl_orders.make_cloid(hl_orders.Leg.ENTRY, row['id'], 1))
    venue.oid_orders[500]['timestamp'] = venue.now_ms - 600_000
    return row


def add_close_job(db, row):
    mid = '%032x' % 9
    db.add_master_close(mid)
    db.add_job(row['id'], 7, mid)


@pytest.mark.parametrize('mode', ['off', 'shadow', 'enforce'])
@pytest.mark.parametrize('sale', [300.0, 1000.0])
async def test_r2_their_sales_never_make_our_filled_entry_unproven(mode, sale, db, venue, make):
    row = pending_row(db, venue)
    theirs_fill(venue, 'B', 1000.0, 0.5, 1000.0, 801, 400_000)
    theirs_fill(venue, 'A', sale, 0.5, 2000.0, 900)
    venue.set_position(WALLET, 'ADA', 2000.0 - sale, 0.43)
    g, world = world_of(db, venue)
    world.advance(300)
    for _ in range(3):
        await tick(g, mode, full=True)
        world.advance(250)
    g._pool.shutdown(wait=False)
    assert db.errors('GUARDIAN_ROW_ENTRY_UNPROVEN') == []
    assert db.positions[row['id']]['entry_order_id'] == '500'
    if mode == 'enforce':
        assert stops(venue) == [OURS] and venue.szi(WALLET, 'ADA') == 2000.0 - sale
    else:
        assert venue.szi(WALLET, 'ADA') == 1000.0 - sale and our_sells(venue) == OURS


async def test_r3_a_close_sells_nothing_of_a_position_reopened_after_ours_crossed_zero(loop, db, venue, make):
    row, sl, tp = arm(db, venue, extra=0)
    theirs_fill(venue, 'A', OURS, 0.52, OURS, 900, 30_000)              # closed by hand
    for oid in (sl, tp):
        venue.external_cancel(WALLET, oid)                              # HL drops reduce-only triggers
    theirs_fill(venue, 'B', OURS, 0.51, 0.0, 901, 20_000)               # their own new long
    venue.set_position(WALLET, 'ADA', OURS, 0.51)
    add_close_job(db, row)
    await loop.process_close_jobs()
    assert [n for n, _ in exchange_calls(venue) if n == 'order'] == [] and venue.szi(WALLET, 'ADA') == OURS
    assert db.job(row['id'])['status'] == 'done'
    m = make()
    await check(m, db, row)
    make.clock['t'] += 700                   # their new position is the same size: proven at the next re-check
    await check(m, db, row)
    [trade] = db.trades
    assert (trade['position_size'], trade['exit_price']) == (OURS, pytest.approx(0.52))


@pytest.mark.parametrize('n', [1, 10])
async def test_r4_a_crossing_decides_even_while_an_exit_order_is_unidentified(n, db, venue, make):
    row, sl, tp = arm(db, venue, extra=0)
    for i in range(n):
        theirs_fill(venue, 'A', OURS / n, 0.52, OURS - i * OURS / n, 900 + i, 30_000 - i)
    for oid in (sl, tp):
        venue.external_cancel(WALLET, oid)
    theirs_fill(venue, 'B', OURS, 0.51, 0.0, 950, 20_000)
    venue.set_position(WALLET, 'ADA', OURS, 0.51)
    g, world = world_of(db, venue)
    await tick(g, 'enforce', full=True)
    g._pool.shutdown(wait=False)
    assert exchange_calls(venue) == []


async def test_r4_the_monitor_takes_our_legs_off_their_new_position_while_an_order_is_unidentified(make, db, venue):
    row, sl, tp = arm(db, venue, extra=0)
    for i in range(10):
        theirs_fill(venue, 'A', 100.0, 0.52, OURS - i * 100.0, 900 + i, 30_000 - i)
    theirs_fill(venue, 'B', OURS, 0.51, 0.0, 950, 20_000)
    venue.set_position(WALLET, 'ADA', OURS, 0.51)
    m = make()
    await check(m, db, row)                  # same size as ours: the fills are read at the next re-check
    make.clock['t'] += 700
    await check(m, db, row)                                             # 8 of the 10 orders looked up
    assert resting(venue) == {} and db.positions[row['id']]['status'] == 'open' and db.trades == []


async def test_r5_a_partial_exit_of_ours_is_kept_and_only_the_rest_comes_from_their_fills(make, db, venue):
    row, sl, tp = arm(db, venue, extra=500.0)
    theirs_fill(venue, 'A', 500.0, 0.60, 1500.0, 900, 100_000)          # their own units, at 0.60
    venue.set_position(WALLET, 'ADA', 1000.0, 0.5)
    sold(venue, sl, 900.0, 0.45)
    theirs_fill(venue, 'A', 100.0, 0.45, 100.0, 902, 500)
    venue.set_position(WALLET, 'ADA', 0)
    m = make()
    await check(m, db, row)
    [trade] = db.trades
    # 900 from our stop at 0.45; only the missing 100 from the time-ordered fills that are not ours (0.60)
    assert trade['position_size'] == OURS
    assert trade['profit_usd'] == pytest.approx((900 * 0.45 + 100 * 0.60) - OURS * 0.5)


async def test_r6_one_blind_stop_per_row_ever_across_restarts(db, venue, make):
    row, sl, tp = arm(db, venue, extra=2500.0)
    venue.external_cancel(WALLET, sl)
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))
    g, world = world_of(db, venue)
    for i in range(6):
        if i == 3:                                                      # a restart forgets everything in memory
            g._pool.shutdown(wait=False)
            g, world = world_of(db, venue)
            world.advance(5000)
        await tick(g, 'enforce', full=True)
        for o in list(venue.orders(WALLET)):
            if o['orderType'] == 'Stop Market':
                sold(venue, o['oid'], float(o['sz']), 0.45, cloid=o['cloid'])      # a dip, then recovery
        world.advance(700)
    g._pool.shutdown(wait=False)
    assert len([n for n, _ in exchange_calls(venue) if n == 'order']) == 1
    assert venue.szi(WALLET, 'ADA') == 2500.0 and db.errors('GUARDIAN_SL_UNPROVEN_LIMIT')


@pytest.mark.parametrize('mode', ['shadow', 'enforce'])
async def test_r7_the_row_follows_our_entry_fill_down(mode, db, venue, make):
    row, sl, tp = arm(db, venue, status='needs_recovery', extra=0)
    venue.acct(WALLET)['fills'].clear()
    venue.add_fill(WALLET, 'ADA', 'B', 600.0, 0.5, 'Open Long', venue.now_ms - 600_000, 500, 0.0)
    venue._record(500, WALLET, 'ADA', True, OURS, 400.0, 0.5, 'canceled', None)    # HL: the rest never filled
    theirs_fill(venue, 'B', 400.0, 0.5, 600.0, 801, 400_000)
    for oid in (sl, tp):
        venue.external_cancel(WALLET, oid)
    g, world = world_of(db, venue)
    world.advance(300)
    await tick(g, mode, full=True)
    g._pool.shutdown(wait=False)
    if mode == 'enforce':
        assert stops(venue) == [600.0] and venue.szi(WALLET, 'ADA') == OURS
    else:
        assert venue.szi(WALLET, 'ADA') == 400.0


async def test_r7_the_monitor_bills_what_our_entry_filled(make, db, venue):
    row, sl, tp = arm(db, venue, extra=0)
    venue.acct(WALLET)['fills'].clear()
    venue.add_fill(WALLET, 'ADA', 'B', 600.0, 0.5, 'Open Long', venue.now_ms - 600_000, 500, 0.0)
    venue._record(500, WALLET, 'ADA', True, OURS, 400.0, 0.5, 'canceled', None)    # HL: the rest never filled
    theirs_fill(venue, 'B', 400.0, 0.5, 600.0, 801, 400_000)
    theirs_fill(venue, 'A', OURS, 0.52, OURS, 900)                      # all closed by hand
    venue.set_position(WALLET, 'ADA', 0)
    await check(make(), db, row)
    [trade] = db.trades
    assert (trade['position_size'], trade['profit_usd']) == (600.0, pytest.approx(12.0))


async def test_r8_an_unreadable_entry_is_asked_every_tick_at_first_then_backs_off(db, venue, make):
    pending_row(db, venue)
    venue.script('query_order_by_cloid', lambda *a: ConnectionError('down'))
    g, world = world_of(db, venue)
    world.advance(300)
    asked = []
    for _ in range(12):
        before = venue.names().count('query_order_by_cloid')
        await tick(g, 'shadow')
        asked.append(venue.names().count('query_order_by_cloid') > before)
        world.advance(30)
    g._pool.shutdown(wait=False)
    assert asked[:3] == [True, True, True] and sum(asked) <= 7


# ---------------------------------------------------------------- R1: a CLOSE job that waits
async def test_r1_a_waiting_close_leaves_the_guardian_free_to_place_the_stop_only(loop, db, venue, make):
    row, sl, tp = arm(db, venue, extra=0)
    venue.external_cancel(WALLET, sl)
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))
    add_close_job(db, row)
    g, world = world_of(db, venue)
    db.job(row['id'])['created_at'] = db.now()
    for _ in range(3):
        await loop.process_close_jobs()
        await tick(g, 'enforce', full=True)
        world.advance(250)
    g._pool.shutdown(wait=False)
    assert stops(venue) == [OURS] and db.job(row['id'])['status'] == 'pending' and our_sells(venue) == 0
    assert [a[5]['trigger']['tpsl'] for n, a in exchange_calls(venue) if n == 'order'] == ['sl']


@pytest.mark.parametrize('status', ['open', 'needs_recovery'])
async def test_r1_the_guardian_never_closes_or_places_a_tp_beside_a_waiting_close(status, db, venue, make):
    row, sl, tp = arm(db, venue, extra=0, status=status)
    venue.external_cancel(WALLET, sl)
    venue.external_cancel(WALLET, tp)
    add_close_job(db, row)
    db.job(row['id'])['last_error'] = 'TP cancel failed'
    g, world = world_of(db, venue)
    venue.mids['ADA'] = venue.marks['ADA'] = 0.40                      # past the stop: it would close
    world.advance(300)
    for _ in range(2):
        await tick(g, 'enforce', full=True)
        world.advance(250)
    g._pool.shutdown(wait=False)
    assert our_sells(venue) == 0 and venue.szi(WALLET, 'ADA') == OURS
    assert all(a[5]['trigger']['tpsl'] == 'sl' for n, a in exchange_calls(venue) if n == 'order')
    assert db.errors('GUARDIAN_CLOSE_JOB_WAITING_NO_STOP') or stops(venue) == [OURS]


@pytest.mark.parametrize('tp_filled', [0.0, 100.0])
async def test_r1_after_our_tp_cancel_the_close_is_still_proven_by_the_tps_own_status(tp_filled, loop, db, venue,
                                                                                     make):
    row, sl, tp = arm(db, venue, extra=0)
    venue._record(sl, WALLET, 'ADA', False, OURS, OURS, 0.45, 'open', None)
    venue._record(tp, WALLET, 'ADA', False, OURS, OURS - tp_filled, 0.55, 'open', None)
    venue.external_cancel(WALLET, tp)
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))
    add_close_job(db, row)
    await loop.process_close_jobs()
    assert venue.szi(WALLET, 'ADA') == (OURS if tp_filled else 0.0)


async def test_r1_a_waiting_close_mail_does_not_claim_the_stop_was_checked(loop, db, venue, make, notes, monkeypatch):
    mails = []

    async def _notify(title, details, level='warning'):
        mails.append(str(details))
        return True
    monkeypatch.setattr(htl, 'notify_admin', _notify)
    row, sl, tp = arm(db, venue)
    venue.external_cancel(WALLET, sl)
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))
    add_close_job(db, row)
    await loop.process_close_jobs()
    assert mails and not any('SL is kept' in d for d in mails)


@pytest.mark.parametrize('fields, age_s, busy', [
    ({}, 0, True),                                                  # just made or an attempt just started
    ({}, 600, False),                                               # never ran (jobs off, or a crashed attempt)
    ({'last_error': 'TP cancel failed'}, 0, False),                 # waiting, nothing sent
    ({'last_error': 'close order unresolved', 'pending_cloid': '0x' + '1' * 32}, 600, True)])
async def test_r1_which_pending_close_jobs_make_the_user_busy(fields, age_s, busy, db, venue, make):
    row, sl, tp = arm(db, venue)
    add_close_job(db, row)
    g, world = world_of(db, venue)
    db.job(row['id']).update(fields, updated_at=db.now())
    world.advance(age_s)
    assert await g._busy(7) is busy
    g._pool.shutdown(wait=False)


# ---------------------------------------------------------------- R1 / R3 follow-ups
@pytest.mark.parametrize('job_status, row_status, cloid, busy, waiting', [
    ('deferred', 'open', None, False, True),           # deferred, then the lane restored the row: the job will run
    ('deferred', 'open', 'sent', True, True),
    ('deferred', 'needs_recovery', 'sent', True, False),
    ('deferred', 'needs_recovery', None, False, False),     # the lane stays free (deadlock otherwise)
    ('pending', 'needs_recovery', None, False, True)])
async def test_r1_deferred_close_jobs(job_status, row_status, cloid, busy, waiting, db, venue, make):
    row, sl, tp = arm(db, venue, status=row_status)
    add_close_job(db, row)
    g, world = world_of(db, venue)
    db.job(row['id']).update(status=job_status, pending_cloid='0x' + '1' * 32 if cloid else None,
                             last_error='x', updated_at=db.now())
    assert (await g._busy(7), await g._close_waiting(db.positions[row['id']])) == (busy, waiting)
    g._pool.shutdown(wait=False)


async def test_r1_a_deferred_attempt_running_on_an_open_row_is_busy(db, venue, make):
    row, sl, tp = arm(db, venue)
    add_close_job(db, row)
    g, world = world_of(db, venue)
    db.job(row['id']).update(status='deferred', last_error=None, updated_at=db.now())
    assert await g._busy(7) is True
    db.positions[row['id']]['status'] = 'needs_recovery'
    assert await g._busy(7) is False
    g._pool.shutdown(wait=False)


@pytest.mark.parametrize('mark', [0.5, 0.40])
async def test_r1_unreadable_close_jobs_allow_the_stop_and_nothing_else(mark, db, venue, make):
    row, sl, tp = arm(db, venue, extra=0)
    venue.external_cancel(WALLET, sl)
    venue.external_cancel(WALLET, tp)
    db.fail_next += [('hlg:close_waiting', RuntimeError('db'))] * 9
    g, world = world_of(db, venue)
    venue.mids['ADA'] = venue.marks['ADA'] = mark
    await tick(g, 'enforce', full=True)
    g._pool.shutdown(wait=False)
    assert our_sells(venue) == 0 and db.errors('GUARDIAN_CLOSE_JOBS_UNREADABLE')
    assert [a[5]['trigger']['tpsl'] for n, a in exchange_calls(venue) if n == 'order'] == (['sl'] if mark == 0.5
                                                                                        else [])


@pytest.mark.parametrize('coin, orig', [('BTC', OURS), ('ADA', 400.0)])
async def test_r1_the_tp_status_proof_needs_the_coin_and_the_rows_full_size(coin, orig, loop, db, venue, make):
    row, sl, tp = arm(db, venue, extra=0)
    venue._record(tp, WALLET, coin, False, orig, orig, 0.55, 'open', None)
    venue.external_cancel(WALLET, tp)
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))
    add_close_job(db, row)
    await loop.process_close_jobs()
    assert venue.szi(WALLET, 'ADA') == OURS and db.job(row['id'])['status'] == 'pending'


async def test_r3_a_crossed_close_takes_our_legs_off_their_position(loop, db, venue, make):
    row, sl, tp = arm(db, venue, extra=0)
    theirs_fill(venue, 'A', OURS, 0.52, OURS, 900, 30_000)
    theirs_fill(venue, 'B', OURS, 0.51, 0.0, 901, 20_000)
    venue.set_position(WALLET, 'ADA', OURS, 0.51)                      # our legs still rest on it
    add_close_job(db, row)
    await loop.process_close_jobs()
    assert resting(venue) == {} and db.job(row['id'])['status'] == 'done'
    assert [n for n, _ in exchange_calls(venue) if n == 'order'] == []
    m = make()
    await check(m, db, row)
    make.clock['t'] += 700
    await check(m, db, row)
    assert len(db.trades) == 1
