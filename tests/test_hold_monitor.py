"""
position_monitor for wave 3 (plan T2 and T9): TIME / LEADER only from the CLOSE job's own fills, the pre-row time of
the newest delivery, and the BNB hold's own exit labels, sit-outs and reviews.
"""
import os

import pytest
from cryptography.fernet import Fernet

from tests.fakes import fake_hl                       # installs the SDK stubs first
from tests.fakes.fake_hl import creds, fast_sleep, venue  # noqa: F401  (fixtures)
from tests.fakes.fake_hold import HoldDB, add_bnb
from tests.fakes.fake_pool import FakePool
from tests.test_position_monitor import (UID, check, db, entry_fill, exit_fill, make, notes,  # noqa: F401
                                         position, utc_of)

import position_monitor as pm


# ================================================================ T2: the label needs the CLOSE job's own fill
@pytest.mark.parametrize('hint', ['TIME', 'LEADER'])
async def test_a_sale_that_was_not_the_close_jobs_is_never_labelled(make, db, venue, hint):
    row = position(db, venue, exit_hint=hint, close_fill_qty=100.0, close_job_fill_qty=None)   # a guardian sale
    entry_fill(venue)
    exit_fill(venue)
    await check(make(), db, row)
    assert [t['exit_type'] for t in db.trades] == ['SL']


@pytest.mark.parametrize('hint', ['TIME', 'LEADER'])
async def test_the_close_jobs_fill_labels_the_exit(make, db, venue, hint):
    row = position(db, venue, exit_hint=hint, close_fill_qty=100.0, close_job_fill_qty=100.0)
    entry_fill(venue)
    exit_fill(venue)
    await check(make(), db, row)
    assert [t['exit_type'] for t in db.trades] == [hint]


async def test_an_old_delivery_does_not_pull_the_anchor_before_the_customers_own_sale(make, db, venue):
    """A re-offer reuses the signal: the older delivery's stamp must not make an earlier sale our exit."""
    row = position(db, venue, entry_order_id='unknown')
    sig = db.add_signal('s')
    db.add_delivery(UID, sig['id'], acknowledged_at=utc_of(venue.now_ms - 5 * 3_600_000))
    db.add_delivery(UID, sig['id'], acknowledged_at=utc_of(venue.now_ms - 100_000))
    row['signal_id'] = sig['id']
    exit_fill(venue, px=0.7, ms=-4 * 3_600_000, pnl=20.0, oid=899)     # the customer's own sale, hours earlier
    entry_fill(venue, ms=-90_000)
    exit_fill(venue, ms=-80_000)
    await check(make(), db, row)
    assert [t['exit_price'] for t in db.trades] == [0.45]


# ================================================================ T9: the monitor by kind (BNB hold)
BNB_WALLET = '0x%040x' % UID
MTID = 'b' * 32


@pytest.fixture
def hold_db(venue):
    d = HoldDB()
    d.clock = utc_of(venue.now_ms)
    return d


@pytest.fixture
def hold_make(venue, hold_db, creds, notes, fast_sleep, monkeypatch):
    monkeypatch.setattr(pm, 'cipher', Fernet(os.environ['CREDENTIALS_ENCRYPTION_KEY'].encode()))
    hold_db.add_user(UID, encrypt=creds)
    add_bnb(venue, 600.0)
    return lambda: pm.PositionMonitor(FakePool(hold_db))


def hold(db, venue, **kw):
    """An open BNB hold of 2 with its stop at 570 resting; the venue position is already gone."""
    sig = db.add_signal('sig-hold', strategy='hold')
    sig.update(master_trade_id=MTID)
    sl = venue.add_order(BNB_WALLET, 'BNB', 'A', 2, 570.0, 'Stop Market')
    fields = dict(user_id=UID, signal_id=sig['id'], kind='hold', symbol='BNB/USDT', hl_coin='BNB',
                  entry_order_id='700', sl_order_id=str(sl), tp_order_id=None, target_sl=570.0, target_tp=None,
                  quantity=2.0, entry_fill_price=600.0, status='open', exit_hint=None, close_fill_qty=None,
                  close_job_fill_qty=None)
    fields.update(kw)
    return db.add_position(**fields)


def bnb_fill(venue, side, sz, px, ms, oid, start=2.0):
    venue.add_fill(BNB_WALLET, 'BNB', side, sz, px, 'x', venue.now_ms + ms, oid, start)


def bnb_entry(venue, ms=-600_000):
    bnb_fill(venue, 'B', 2.0, 600.0, ms, 700, start=0.0)


def bnb_exit(venue, px, ms=-60_000, oid=900, sz=2.0, start=2.0):
    bnb_fill(venue, 'A', sz, px, ms, oid, start=start)


async def test_a_hold_exit_at_the_stop_is_sl_one_trade_and_a_sitout(hold_make, hold_db, venue):
    row = hold(hold_db, venue)
    bnb_entry(venue)
    bnb_exit(venue, 569.0)
    monitor = hold_make()
    await check(monitor, hold_db, row)
    await check(monitor, hold_db, row)
    assert [(t['exit_type'], t['profit_usd']) for t in hold_db.trades] == [('SL', -62.0)]
    assert hold_db.sitouts == {(UID, MTID): 'STOPPED_OUT'} and hold_db.positions[row['id']]['status'] == 'closed'
    assert venue.orders(BNB_WALLET, 'BNB') == []


async def test_a_hold_closed_by_the_leader_is_leader_and_its_stop_is_cancelled(hold_make, hold_db, venue):
    row = hold(hold_db, venue, exit_hint='LEADER', close_fill_qty=2.0, close_job_fill_qty=2.0)
    bnb_entry(venue)
    bnb_exit(venue, 640.0)
    await check(hold_make(), hold_db, row)
    assert [t['exit_type'] for t in hold_db.trades] == ['LEADER']
    assert hold_db.sitouts == {} and venue.orders(BNB_WALLET, 'BNB') == []


@pytest.mark.parametrize('customer_bnb', [False, True])
async def test_an_unexplained_hold_exit_is_reviewed_not_billed(hold_make, hold_db, venue, customer_bnb):
    row = hold(hold_db, venue)
    bnb_entry(venue)
    bnb_exit(venue, 570.0 * 1.05, start=5.0 if customer_bnb else 2.0)
    if customer_bnb:
        venue.set_position(BNB_WALLET, 'BNB', 3.0, 600.0)
        ours_exit = venue.acct(BNB_WALLET)['fills'][-1]
        ours_exit['oid'] = int(hold_db.positions[row['id']]['sl_order_id'])    # our own order sold our share
    await check(hold_make(), hold_db, row)
    assert hold_db.positions[row['id']]['status'] == 'needs_review' and hold_db.trades == []
    assert hold_db.sitouts == {(UID, MTID): 'NEEDS_REVIEW'} and venue.orders(BNB_WALLET, 'BNB') == []
    assert profit_of(hold_db) == 0
    if customer_bnb:
        assert venue.szi(BNB_WALLET, 'BNB') == 3.0


def profit_of(db):
    return db.users[UID].get('current_cycle_profit', 0)


async def test_a_later_customer_round_trip_does_not_change_our_exit(hold_make, hold_db, venue):
    row = hold(hold_db, venue)
    bnb_entry(venue)
    bnb_exit(venue, 570.0, ms=-60_000)
    bnb_fill(venue, 'B', 3.0, 700.0, -40_000, 901, start=0.0)
    bnb_exit(venue, 710.0, ms=-30_000, oid=902, sz=3.0, start=3.0)
    await check(hold_make(), hold_db, row)
    assert [(t['exit_price'], t['exit_type']) for t in hold_db.trades] == [(570.0, 'SL')]


async def test_a_failed_sitout_write_still_records_the_trade(hold_make, hold_db, venue):
    row = hold(hold_db, venue)
    bnb_entry(venue)
    bnb_exit(venue, 570.0)
    hold_db.fail_next.append(('mon:sitout', RuntimeError('db')))
    await check(hold_make(), hold_db, row)
    assert len(hold_db.trades) == 1 and hold_db.errors('HOLD_SITOUT_FAILED')


async def test_a_hold_without_a_signal_is_reviewed_never_matched(hold_make, hold_db, venue, monkeypatch):
    row = hold(hold_db, venue, signal_id=None)
    bnb_entry(venue)
    bnb_exit(venue, 570.0)

    async def matched(*a):
        raise AssertionError('a hold is never matched to a signal by symbol')
    monitor = hold_make()
    monkeypatch.setattr(monitor, 'find_matching_signal', matched)
    await check(monitor, hold_db, row)
    assert hold_db.positions[row['id']]['status'] == 'needs_review' and hold_db.trades == []


@pytest.mark.parametrize('closed', ['ADA', 'BNB'])
async def test_one_coin_closed_while_the_other_is_open(hold_make, hold_db, venue, closed):
    bnb = hold(hold_db, venue)
    ada = hold_db.add_position(user_id=UID, signal_id=None, entry_order_id='500', sl_order_id=None,
                               tp_order_id=None, quantity=100.0, entry_fill_price=0.5, status='open',
                               exit_hint=None, close_fill_qty=None, target_sl=0.45, target_tp=0.55)
    ada['signal_id'] = hold_db.add_signal('ada')['id']
    bnb_entry(venue)
    venue.add_fill(BNB_WALLET, 'ADA', 'B', 100.0, 0.5, 'x', venue.now_ms - 600_000, 500, 0.0)
    if closed == 'ADA':
        venue.set_position(BNB_WALLET, 'BNB', 2.0, 600.0)
        venue.add_fill(BNB_WALLET, 'ADA', 'A', 100.0, 0.45, 'x', venue.now_ms - 60_000, 901, 100.0)
        row, other = ada, bnb
    else:
        venue.set_position(BNB_WALLET, 'ADA', 100.0, 0.5)
        bnb_exit(venue, 570.0)
        row, other = bnb, ada
    stops = len(venue.orders(BNB_WALLET, 'BNB'))
    await check(hold_make(), hold_db, row)
    assert [t['symbol'].split('/')[0] for t in hold_db.trades] == [closed]
    assert hold_db.positions[other['id']]['status'] == 'open'
    if closed == 'ADA':
        assert len(venue.orders(BNB_WALLET, 'BNB')) == stops


async def test_the_open_positions_read_carries_the_kind(hold_make, hold_db, venue):
    hold(hold_db, venue)
    [p] = await hold_make().get_open_positions()
    assert p['kind'] == 'hold'


@pytest.mark.parametrize('price,expected', [(570.0, 'SL'), (581.4, 'SL'), (581.5, None), (500.0, 'SL'),
                                            (float('nan'), None), (0, None), (-1, None), ('x', None), (None, None)])
def test_hold_exit_type_by_price(monkeypatch, price, expected):
    monkeypatch.delenv('HOLD_SL_MATCH_PCT', raising=False)
    assert pm.hold_exit_type({'target_sl': 570.0, 'target_tp': 1.0}, None, price) == expected


@pytest.mark.parametrize('tol,expected', [('', 'SL'), ('0.1', 'SL'), ('0', None), ('0.5', None), ('-0.1', None),
                                          ('nan', None), ('junk', None)])
def test_hold_exit_type_tolerance(monkeypatch, tol, expected):
    monkeypatch.setenv('HOLD_SL_MATCH_PCT', tol)
    assert pm.hold_exit_type({'target_sl': 570.0}, None, 575.0) == expected
    assert pm.hold_exit_type({'target_sl': 570.0}, 'LEADER', 900.0) == 'LEADER'


@pytest.mark.parametrize('sl', [None, 0, -1, float('inf'), 'x'])
def test_hold_exit_type_without_a_stop_and_the_time_hint(monkeypatch, sl):
    monkeypatch.delenv('HOLD_SL_MATCH_PCT', raising=False)
    assert pm.hold_exit_type({'target_sl': sl}, None, 570.0) is None
    assert pm.hold_exit_type({'target_sl': 570.0}, 'TIME', 900.0) is None


# ================================================================ a hold's CLOSE job and flat reads
class BusyJobs(HoldDB):
    """The exit-label read with its job_busy column (a pending CLOSE job of the row)."""

    def _t1c_exit_hint(self, verb, s, args):
        out = super()._t1c_exit_hint(verb, s, args)
        if out and 'AS job_busy' in s and "cj.status = 'pending'" in s:
            job = self.close_jobs.get(args[0])
            out[0]['job_busy'] = 1 if job and job['status'] == 'pending' else None
        return out


@pytest.mark.parametrize('rebought', [0.0, 3.0])
async def test_the_monitor_waits_while_a_holds_close_job_runs(rebought, hold_make, hold_db, venue):
    hold_db.__class__ = BusyJobs
    row = hold(hold_db, venue, exit_hint='LEADER')
    hold_db.add_job(row['id'], UID, MTID)
    bnb_entry(venue)
    bnb_exit(venue, 600.0, oid=int(row['sl_order_id']))       # an order recorded as ours
    if rebought:                                           # the coin is not flat: the own-share path
        venue.set_position(BNB_WALLET, 'BNB', rebought, 600.0)
    monitor = hold_make()
    await check(monitor, hold_db, row)
    assert hold_db.trades == [] and row['status'] == 'open'
    hold_db.close_jobs[row['id']]['status'] = 'failed'
    row['close_job_fill_qty'] = 2.0
    await check(monitor, hold_db, row)
    assert [t['exit_type'] for t in hold_db.trades] == ['LEADER']


async def test_one_false_flat_read_does_not_end_a_hold(hold_make, hold_db, venue):
    row = hold(hold_db, venue)
    bnb_entry(venue)
    bnb_exit(venue, 570.0, sz=1.0)                         # our stop sold half
    venue.set_position(BNB_WALLET, 'BNB', 1.0, 600.0)
    monitor, now = hold_make(), [1000.0]
    monitor._clock = lambda: now[0]
    for _ in range(2):                                     # ten minutes apart, each time one reply without BNB
        venue.script('user_state', lambda address, *a: {
            'assetPositions': [], 'marginSummary': {'accountValue': '1', 'totalMarginUsed': '0'},
            'withdrawable': '1'}, times=1)
        await check(monitor, hold_db, row)
        now[0] += 700
    assert hold_db.trades == [] and row['status'] == 'open'
