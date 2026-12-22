"""
Parity spec 1.12: the recovery lane proves ownership by client order id.

A customer's own order, at any price, size or kind, is never adopted, replaced, cancelled or taken for our entry;
a 'pending-entry' row is decided by the status and filled size of its three entry cloids.
"""
from datetime import timedelta

import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_pool import FakeDB, FakePool
from tests.test_entry_kill_recovery import (ACTIVE, MODES, WALLET, Kill, exchange_calls, guardian, make_signal,
                                            make_user, nr_row, resting, rows, tapped, tick)

import follower_guard
import hl_orders
import hosted_trading_loop as htl
import order_utils
import position_guardian as pg

@pytest.fixture(autouse=True)
def _setup(monkeypatch):
    follower_guard._inflight.clear()
    monkeypatch.setattr(order_utils, '_thread_sleep', lambda s: None)
    yield
    follower_guard._inflight.clear()


@pytest.fixture
def db():
    return FakeDB()


def order(venue, cloid, px, kind='Stop Market', qty=4000.0, side='A', listed=True, **kw):
    """A resting order HL also answers for by oid / cloid. listed=False: frontendOpenOrders omits its cloid."""
    oid = venue.add_order(WALLET, 'ADA', side, qty, px, kind, **kw)
    venue.acct(WALLET)['orders'][-1]['cloid'] = cloid if listed else None
    venue._record(oid, WALLET, 'ADA', side == 'B', qty, qty, px, 'open', cloid)
    return oid


def cloid(leg, row_id, seq=1):
    return hl_orders.make_cloid(getattr(hl_orders.Leg, leg), row_id, seq)


def filled_entry(venue, row_id, qty=4000.0, seq=1, c=None, status='filled'):
    """Our entry IOC as HL knows it: status, size and (when it filled) its fill."""
    oid = venue.next_oid()
    venue._record(oid, WALLET, 'ADA', True, 4000.0, 4000.0 - qty, 0.5, status,
                  c if c is not None else cloid('ENTRY', row_id, seq))
    if qty:
        venue.add_fill(WALLET, 'ADA', 'B', qty, 0.5, 'Open Long', venue.now_ms, oid)
    return oid


async def rounds(g, world, mode, n=3, full=False):
    for _ in range(n):
        await tick(g, mode, full=full)
        world.advance(130)
    g._pool.shutdown(wait=False)


def lookups(venue):
    return [a[1] for t, n, a in venue.calls if n == 'query_order_by_oid']


# ---------------------------------------------------------------- the pending-entry verdict
@pytest.mark.parametrize('ioc', ['absent', 'rejected_unknown', 'rejected_recorded'])
@pytest.mark.parametrize('mode', MODES)
async def test_a_hand_opened_position_in_the_kill_gap_ends_the_row_not_entered(mode, ioc, db, venue, creds, notes,
                                                                              fast_sleep, monkeypatch):
    monkeypatch.setenv('GUARDIAN_MODE', mode)
    user, signal = make_user(db, creds), make_signal(db)
    g, world = guardian(db, venue)
    loop = htl.HostedTradingLoop(FakePool(db))
    if ioc != 'absent':
        venue.script('order', lambda a, c, b, sz, px, ot, ro: fake_hl.err_status('could not immediately match'),
                     times=1)

    def die(when, kind, label):
        if (when, label) == (('before', 'all_mids') if ioc == 'absent' else ('after', 'order:ioc')):
            raise Kill()
    with tapped(db, venue, die), pytest.raises(Kill):
        await loop.execute_trade(user, signal)
    follower_guard._inflight.clear()
    [row] = rows(db)
    assert row['entry_order_id'] == 'pending-entry'
    if ioc == 'rejected_recorded':
        filled_entry(venue, row['id'], qty=0, status='rejected')
    world.advance(200)
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    venue.add_fill(WALLET, 'ADA', 'B', 4000.0, 0.5, 'Open Long', venue.now_ms - 190_000, 999)   # inside today's window
    before = len(exchange_calls(venue))
    await rounds(g, world, mode, full=True)
    assert [(r['status'], r['entry_order_id']) for r in rows(db)] == [('closed_manual', 'not-entered')]
    assert exchange_calls(venue)[before:] == [] and venue.szi(WALLET, 'ADA') == 4000.0
    venue.set_position(WALLET, 'ADA', 0.0)                                    # they close their own trade
    async with FakePool(db).acquire() as conn:
        assert await conn.fetchrow(htl.SQL_ENTRY_BLOCKER, 7, row['signal_id'], 'ADA') is None


@pytest.mark.parametrize('held', [(9000.0, 0.5), (-4000.0, 0.5)])
async def test_their_larger_or_opposite_position_does_not_keep_a_never_entered_row(held, db, venue, creds, notes,
                                                                                  fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    nr_row(db)
    world.advance(200)
    venue.set_position(WALLET, 'ADA', *held)
    await rounds(g, world, 'enforce', n=1)
    assert [r['entry_order_id'] for r in rows(db)] == ['not-entered'] and exchange_calls(venue) == []


async def test_a_pending_row_is_not_judged_before_180_s(db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    nr_row(db)
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    world.advance(170)
    await tick(g, 'enforce')
    g._pool.shutdown(wait=False)
    assert exchange_calls(venue) == [] and [r['entry_order_id'] for r in rows(db)] == ['pending-entry']


async def test_our_filled_entry_is_recorded_and_bracketed(db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    row = nr_row(db)
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    oid = filled_entry(venue, row['id'], seq=2)
    venue.add_fill(WALLET, 'ADA', 'B', 10.0, 0.5, 'Open Long', venue.now_ms, 999)      # theirs, already sold again
    venue.add_fill(WALLET, 'ADA', 'A', 10.0, 0.5, 'Close Long', venue.now_ms - 1000, 998)
    world.advance(200)
    await rounds(g, world, 'enforce', n=2)
    assert db.positions[row['id']]['entry_order_id'] == str(oid)
    assert [r['status'] for r in rows(db)] == ['open']


@pytest.mark.parametrize('case', ['two_filled', 'unreadable', 'still_open'])
async def test_what_cannot_be_proven_is_left_alone(case, db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    row = nr_row(db)
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    if case == 'two_filled':
        filled_entry(venue, row['id'], qty=2000.0, seq=1)
        filled_entry(venue, row['id'], qty=2000.0, seq=2)
    elif case == 'still_open':
        filled_entry(venue, row['id'], qty=0, status='open')
    else:
        venue.script('query_order_by_cloid', lambda *a: ConnectionError('down'))
    world.advance(200)
    await rounds(g, world, 'enforce', n=2)
    assert exchange_calls(venue) == [] and venue.szi(WALLET, 'ADA') == 4000.0
    assert [(r['status'], r['entry_order_id']) for r in rows(db)] == [('needs_recovery', 'pending-entry')]
    assert db.errors('GUARDIAN_ROW_ENTRY_UNPROVEN')


@pytest.mark.parametrize('mode', MODES)
async def test_our_entry_sold_to_zero_and_a_new_position_of_theirs_is_handed_over_untouched(mode, db, venue, creds,
                                                                                          notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    row = nr_row(db)
    oid = filled_entry(venue, row['id'], qty=4000.0)
    venue.add_fill(WALLET, 'ADA', 'A', 4000.0, 0.5, 'Close Long', venue.now_ms + 1000, 997, 4000.0)
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)                     # bought again by the customer
    world.advance(200)
    await rounds(g, world, mode, n=2)
    stored = db.positions[row['id']]
    assert (stored['status'], stored['entry_order_id'], stored['quantity']) == ('open', str(oid), 4000.0)
    assert exchange_calls(venue) == [] and venue.szi(WALLET, 'ADA') == 4000.0


@pytest.mark.parametrize('mode', MODES)
async def test_their_units_on_top_never_make_our_filled_entry_unproven(mode, db, venue, creds, notes, fast_sleep):
    """M3: exactly one entry cloid filled = ours. Only that much is bracketed or closed; theirs stays."""
    make_user(db, creds)
    g, world = guardian(db, venue)
    row = nr_row(db)
    venue.set_position(WALLET, 'ADA', 4000.0, 0.45 + 0.05)
    oid = filled_entry(venue, row['id'], qty=1000.0)
    venue.add_fill(WALLET, 'ADA', 'B', 3000.0, 0.5, 'Open Long', venue.now_ms, 999)
    world.advance(200)
    await rounds(g, world, mode, n=2)
    stored = db.positions[row['id']]
    assert (stored['entry_order_id'], stored['quantity'], stored['entry_fill_price']) == (str(oid), 1000.0, 0.5)
    sizes = sorted(float(o['origSz']) for o in venue.orders(WALLET))
    if mode == 'enforce':
        assert sizes == [1000.0, 1000.0] and venue.szi(WALLET, 'ADA') == 4000.0 and stored['status'] == 'open'
    else:                                        # the legacy rule closes OUR share only
        assert venue.szi(WALLET, 'ADA') == 3000.0
    assert not db.errors('GUARDIAN_ROW_ENTRY_UNPROVEN')


@pytest.mark.parametrize('marker_id', ['unknown', 'unknown-after-exception'])
async def test_a_live_builds_unknown_entry_with_the_marker_is_judged_by_cloid(marker_id, db, venue, creds, notes,
                                                                           fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    row = nr_row(db, entry_order_id=marker_id)
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    oid = filled_entry(venue, row['id'])
    world.advance(200)
    await rounds(g, world, 'enforce', n=2)
    assert (db.positions[row['id']]['entry_order_id'], db.positions[row['id']]['status']) == (str(oid), 'open')


@pytest.mark.parametrize('marker', [None, True])
async def test_only_a_row_that_carries_the_cloid_marker_is_called_not_entered(marker, db, venue, creds, notes,
                                                                             fast_sleep):
    """Its entry is in the fills only. No marker (a build without cloids): today's proof. Marker: our cloids exist,
    so all of them absent proves 'not entered'."""
    make_user(db, creds)
    g, world = guardian(db, venue)
    nr_row(db, entry_cloids=marker)
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    venue.add_fill(WALLET, 'ADA', 'B', 4000.0, 0.5, 'Open Long', venue.now_ms, 555)
    world.advance(200)
    await rounds(g, world, 'enforce', n=2)
    [row] = rows(db)
    if marker is None:
        assert (row['status'], row['entry_order_id']) == ('open', '555')
        assert len(venue.orders(WALLET)) == 2
    else:
        assert (row['status'], row['entry_order_id']) == ('closed_manual', 'not-entered')
        assert exchange_calls(venue) == []


async def test_the_pre_row_carries_the_cloid_marker(db, venue, creds, notes, fast_sleep):
    user, signal = make_user(db, creds), make_signal(db)
    loop = htl.HostedTradingLoop(FakePool(db))

    def die(when, kind, label):
        if (when, label) == ('before', 'all_mids'):
            raise Kill()
    with tapped(db, venue, die), pytest.raises(Kill):
        await loop.execute_trade(user, signal)
    [row] = rows(db)
    assert row['entry_cloids'] is True


# ---------------------------------------------------------------- legs
@pytest.mark.parametrize('ours', ['none', 'sl', 'both'])
@pytest.mark.parametrize('mode', MODES)
async def test_a_customers_stop_at_our_level_is_neither_adopted_nor_cancelled(mode, ours, db, venue, creds, notes,
                                                                             fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    row = nr_row(db, entry_order_id='555')
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    theirs = order(venue, None, 0.45)
    sl = order(venue, cloid('SL', row['id']), 0.45) if ours != 'none' else None
    if ours == 'both':
        order(venue, cloid('TP', row['id']), 0.55, 'Take Profit Limit')
    world.advance(200)
    await rounds(g, world, mode, full=True)
    stored = db.positions[row['id']]
    assert theirs in resting(venue)
    assert str(theirs) not in (stored['sl_order_id'], stored['tp_order_id'])
    assert not [a for n, a in exchange_calls(venue) if n == 'cancel' and a[2] == theirs]
    if ours == 'both':
        assert (stored['status'], stored['sl_order_id']) == ('open', str(sl))
        assert sl in resting(venue)


@pytest.mark.parametrize('their_kind', ['whole', 'fixed'])
async def test_their_stop_never_gets_our_moved_stop_cancelled(their_kind, db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    row = nr_row(db, status='open', entry_order_id='555')
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    theirs = order(venue, None, 0.45, qty=4000.0, position_tpsl=their_kind == 'whole')
    ours = order(venue, cloid('SL', row['id']), 0.44)
    tp = order(venue, cloid('TP', row['id']), 0.55, 'Take Profit Limit')
    world.advance(200)
    await rounds(g, world, 'enforce', full=True)
    assert resting(venue) == [theirs, ours, tp] and exchange_calls(venue) == []


@pytest.mark.parametrize('kind', ['other_row', 'wrong_leg', 'foreign', 'none'])
async def test_a_cloid_that_does_not_name_this_row_and_leg_proves_nothing(kind, db, venue, creds, notes,
                                                                         fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    row = nr_row(db, entry_order_id='555')
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    c = {'other_row': cloid('SL', row['id'] + 1), 'wrong_leg': cloid('TP', row['id']),
         'foreign': '0x' + 'ab' * 16, 'none': None}[kind]
    theirs = order(venue, c, 0.45)
    order(venue, cloid('TP', row['id']), 0.55, 'Take Profit Limit')
    world.advance(200)
    await rounds(g, world, 'shadow', n=1)
    assert db.positions[row['id']]['sl_order_id'] != str(theirs) and theirs in resting(venue)
    assert db.errors('GUARDIAN_ROW_LEG_UNPROVEN')


async def test_a_cloid_missing_from_open_orders_is_read_by_oid_once(db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    row = nr_row(db, entry_order_id='555')
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    sl = order(venue, cloid('SL', row['id']), 0.45, listed=False)
    tp = order(venue, cloid('TP', row['id']), 0.55, 'Take Profit Limit', listed=False)
    theirs = order(venue, None, 0.40)
    world.advance(200)
    await rounds(g, world, 'shadow', n=1)
    stored = db.positions[row['id']]
    assert (stored['status'], stored['sl_order_id'], stored['tp_order_id']) == ('open', str(sl), str(tp))
    assert sorted(lookups(venue)) == [sl, tp, theirs]
    await g._own_legs({'user_id': 7, 'api_key': 'k'}, WALLET, 'ADA', [dict(stored, sl_order_id=None,
                      tp_order_id=None)], venue.orders(WALLET), lane=True)
    assert len(lookups(venue)) == 3                                             # cached per oid


async def test_oid_lookups_are_bounded_and_an_unread_one_is_left_alone(db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    row = nr_row(db, entry_order_id='555')
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    theirs = [order(venue, None, 0.40) for _ in range(20)]
    sl = order(venue, cloid('SL', row['id']), 0.45, listed=False)
    venue.script('query_order_by_oid', lambda *a: ConnectionError('down'))
    world.advance(200)
    await tick(g, 'shadow')
    assert len(lookups(venue)) == pg.CLOID_LOOKUPS and db.errors('GUARDIAN_LEG_OWNER_UNKNOWN')
    assert db.positions[row['id']]['sl_order_id'] is None
    assert not [a for n, a in exchange_calls(venue) if n == 'cancel']
    assert set(theirs + [sl]) <= set(resting(venue))
    g._pool.shutdown(wait=False)


async def test_orders_that_never_read_do_not_starve_ours(db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    row = nr_row(db, entry_order_id='555')
    for _ in range(20):
        venue.add_order(WALLET, 'ADA', 'A', 1.0, 0.40)                    # orderStatus: unknownOid, every time
    sl = order(venue, cloid('SL', row['id']), 0.45, listed=False)
    await g._refresh_marks(lane=True)
    found = [await g._own_legs({'user_id': 7, 'api_key': 'k'}, WALLET, 'ADA', [row], venue.orders(WALLET), lane=True)
             for _ in range(3)]
    g._pool.shutdown(wait=False)
    assert found[-1] == {str(sl): row['id']}


@pytest.mark.parametrize('mode', MODES)
async def test_a_flat_coin_loses_our_unrecorded_legs_and_keeps_theirs(mode, db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    row = nr_row(db, entry_order_id='555')
    theirs = order(venue, None, 0.45)
    order(venue, cloid('SL', row['id']), 0.44)                            # ours, off the row's level
    order(venue, cloid('TP', row['id']), 0.55, 'Take Profit Limit')
    world.advance(200)
    for _ in range(4):
        await tick(g, mode, full=True)
        world.advance(250)
    g._pool.shutdown(wait=False)
    assert resting(venue) == [theirs]
    assert not [r for r in rows(db) if r['status'] in ACTIVE]


async def test_the_full_pass_cancels_our_leftover_of_a_closed_row_by_cloid_only(db, venue, creds, notes,
                                                                               fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    row = db.add_position(user_id=7, status='closed', side='BUY', quantity=4000.0, entry_order_id='555',
                          opened_at=world.t - timedelta(hours=1), last_fill_at=world.t - timedelta(minutes=10))
    theirs = order(venue, None, 0.45)
    order(venue, cloid('SL', row['id']), 0.45, listed=False)
    await rounds(g, world, 'enforce', n=1, full=True)
    assert resting(venue) == [theirs]
