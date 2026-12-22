"""
Wave 3 T10: CLOSE jobs of a BNB hold. The leader's close is its only exit: an unfinished job is armed again, one
'flat' read never ends it, and one coin's CLOSE never touches the other.
"""
import time
from datetime import timedelta

import pytest

from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_hold import HoldDB, add_bnb
from tests.fakes.fake_pool import FakePool
from tests.test_entry_kill_recovery import _clean, wallet_of  # noqa: F401
from tests.test_master_close import clog, close_orders, mutations, ro_guard  # noqa: F401

import hl_orders
import hosted_trading_loop as htl

UID, WALLET = 7, wallet_of(7)
MTID, ADA_MTID = 'a' * 32, 'b' * 32


@pytest.fixture
def db():
    return HoldDB()


@pytest.fixture
def loop(venue, db, creds, notes, fast_sleep, clog, ro_guard):
    return htl.HostedTradingLoop(FakePool(db))


def signal_for(db, mtid, strategy):
    s = db.add_signal('sig-' + mtid[:4], strategy=strategy)
    s['master_trade_id'] = mtid
    return s


def arm_hold(db, venue, creds, qty=2.0, held=None, job=True, symbol='BNB/USDT', reason='leader_exit'):
    if UID not in db.users:
        db.add_user(UID, encrypt=creds)
    add_bnb(venue, 600.0)
    venue.now_ms = int(time.time() * 1000)
    venue.set_position(WALLET, 'BNB', qty if held is None else held, 600.0)
    sl = venue.add_order(WALLET, 'BNB', 'A', qty, 540.0, 'Stop Market')
    row = db.add_position(user_id=UID, signal_id=signal_for(db, MTID, 'hold')['id'], symbol='BNB/USDT',
                          hl_coin='BNB', quantity=qty, kind='hold', sl_order_id=str(sl), target_sl=540.0,
                          target_tp=None, exit_hint=None, close_fill_qty=None, entry_order_id='501')
    venue.add_fill(WALLET, 'BNB', 'B', qty, 600.0, 'Open Long', venue.now_ms - 2000, 501)
    if job:
        db.add_master_close(MTID, symbol=symbol, reason=reason)
        db.add_job(row['id'], UID, MTID)
    return row, sl


def arm_ada(db, venue, creds, symbol='ADA/USDT', job=True):
    if UID not in db.users:
        db.add_user(UID, encrypt=creds)
    venue.set_position(WALLET, 'ADA', 100.0, 0.5)
    sl = venue.add_order(WALLET, 'ADA', 'A', 100.0, 0.45, 'Stop Market')
    tp = venue.add_order(WALLET, 'ADA', 'A', 100.0, 0.55, 'Take Profit Limit')
    row = db.add_position(user_id=UID, signal_id=signal_for(db, ADA_MTID, 't1')['id'], quantity=100.0,
                          sl_order_id=str(sl), tp_order_id=str(tp), exit_hint=None, close_fill_qty=None)
    if job:
        db.add_master_close(ADA_MTID, symbol=symbol)
        db.add_job(row['id'], UID, ADA_MTID)
    return row, sl, tp


def sids(venue, coin):
    return [o['oid'] for o in venue.orders(WALLET, coin)]


def age(db, row, minutes=61):
    db.job(row['id'])['updated_at'] -= timedelta(minutes=minutes)


async def test_a_hold_close_sells_our_share_cancels_the_stop_and_counts_as_the_jobs_own(loop, db, venue, creds):
    row, sl = arm_hold(db, venue, creds)
    await loop.process_close_jobs()
    assert db.job(row['id'])['status'] == 'done' and venue.szi(WALLET, 'BNB') == 0 and sids(venue, 'BNB') == []
    assert float(row['close_job_fill_qty']) == 2.0 and row['exit_hint'] == 'LEADER'


@pytest.mark.parametrize('status', ['failed', 'expired', 'done'])
async def test_an_unfinished_hold_job_is_armed_again_an_hour_later(status, loop, db, venue, creds):
    row, _ = arm_hold(db, venue, creds)
    db.job(row['id'])['status'] = status
    age(db, row, 59)
    await loop.process_close_jobs()
    assert db.job(row['id'])['status'] == status and close_orders(venue) == []
    age(db, row, 2)
    await loop.process_close_jobs()
    assert db.job(row['id'])['status'] == 'done' and venue.szi(WALLET, 'BNB') == 0


async def test_a_rearmed_job_with_an_order_out_settles_it_first_and_never_oversells(loop, db, venue, creds):
    row, _ = arm_hold(db, venue, creds, held=6.0)          # 1 of our 2 already sold, 5 are the customer's
    cloid = hl_orders.make_cloid(hl_orders.Leg.CLOSE, row['id'], int(time.time() * 1000) - 90_000_000)
    venue.add_fill(WALLET, 'BNB', 'A', 1.0, 600.0, 'Close Long', venue.now_ms - 1000, 900)
    venue.cloid_orders[cloid] = venue.oid_orders[900]
    venue.oid_orders[900].update(origSz='1.0', sz='0.0', cloid=cloid)
    venue.set_position(WALLET, 'BNB', 6.0, 600.0)
    db.job(row['id']).update(status='expired', pending_cloid=cloid, pending_qty=1.0)
    age(db, row)
    await loop.process_close_jobs()
    assert [a[3] for a in close_orders(venue)] == [1.0] and venue.szi(WALLET, 'BNB') == 5.0
    assert db.job(row['id'])['status'] == 'done' and float(row['close_fill_qty']) == 2.0


@pytest.mark.parametrize('case', ['side', 'symbol', 'ada_failed'])
async def test_a_mismatch_and_an_ada_job_are_never_armed_again(case, loop, db, venue, creds):
    if case == 'ada_failed':
        row, _, _ = arm_ada(db, venue, creds)
        db.job(row['id'])['status'] = 'failed'
    else:
        row, _ = arm_hold(db, venue, creds, symbol='ADA/USDT' if case == 'symbol' else 'BNB/USDT')
        if case == 'side':
            db.master_closes[MTID]['side'] = 'SELL'
        await loop.process_close_jobs()
        job = db.job(row['id'])
        assert job['status'] == 'failed' and job['last_error'].startswith('FAIL_S') and 'MISMATCH' in job['last_error']
        assert db.errors('CLOSE_JOB_FAILED' if case == 'symbol' else 'CLOSE_SIDE_MISMATCH')
    age(db, row)
    await loop.process_close_jobs()
    assert db.job(row['id'])['status'] == 'failed' and mutations(venue) == []


async def test_a_legacy_symbol_format_still_closes_ada(loop, db, venue, creds):
    row, _, _ = arm_ada(db, venue, creds, symbol='ADAUSDT')
    await loop.process_close_jobs()
    assert db.job(row['id'])['status'] == 'done' and venue.szi(WALLET, 'ADA') == 0


@pytest.mark.parametrize('closing', ['BNB', 'ADA'])
async def test_one_coins_close_leaves_the_other_coin_identical(closing, loop, db, venue, creds):
    bnb, _ = arm_hold(db, venue, creds, job=closing == 'BNB')
    ada, _, _ = arm_ada(db, venue, creds, job=closing == 'ADA')
    other = 'ADA' if closing == 'BNB' else 'BNB'
    before = venue.szi(WALLET, other), venue.orders(WALLET, other)
    await loop.process_close_jobs()
    assert venue.szi(WALLET, closing) == 0 and (venue.szi(WALLET, other), venue.orders(WALLET, other)) == before


@pytest.mark.parametrize('short', [False, True])
async def test_unreadable_fills_need_only_the_stop_in_full(short, loop, db, venue, creds):
    row, sl = arm_hold(db, venue, creds)
    if short:
        venue.orders(WALLET, 'BNB')[0]['sz'] = '1.0'
    venue.script('user_fills_by_time', lambda *a: TimeoutError('read timed out'))
    await loop.process_close_jobs()
    if short:
        assert mutations(venue) == [] and db.job(row['id'])['status'] == 'pending'
    else:
        assert venue.szi(WALLET, 'BNB') == 0 and db.job(row['id'])['status'] == 'done'


def flat_once(venue, when=lambda: True):
    """One user_state reply without BNB (a false flat), the first time `when` is true."""
    def reply(address, *a):
        if not when():
            return NotImplemented
        return {'assetPositions': [], 'marginSummary': {'accountValue': '1', 'totalMarginUsed': '0'},
                'withdrawable': '1'}
    venue.script('user_state', reply, times=1)


async def test_one_false_flat_before_any_order_still_closes(loop, db, venue, creds):
    row, sl = arm_hold(db, venue, creds)
    flat_once(venue)
    await loop.process_close_jobs()
    assert venue.szi(WALLET, 'BNB') == 0 and db.job(row['id'])['status'] == 'done'
    names = [n for n, _ in mutations(venue)]
    assert names == ['order', 'cancel']                    # the stop went only after the close


async def test_one_false_flat_after_the_ladder_keeps_the_stop(loop, db, venue, creds, monkeypatch):
    row, sl = arm_hold(db, venue, creds)
    venue.ioc_fill_cap = 0.0001                            # next to nothing sells
    real, done = htl.hl_close_with_verification, []

    async def ladder(*a, **k):
        out = await real(*a, **k)
        done.append(True)                                  # the job's own re-read comes next
        return out
    monkeypatch.setattr(htl, 'hl_close_with_verification', ladder)
    flat_once(venue, lambda: bool(done))
    await loop.process_close_jobs()
    assert venue.szi(WALLET, 'BNB') > 1.9 and sids(venue, 'BNB') == [sl]
    assert db.job(row['id'])['status'] == 'pending'


@pytest.mark.parametrize('held', [0.0, 3.0])
async def test_a_rearmed_done_job_sells_nothing_of_the_customers(held, loop, db, venue, creds):
    row, sl = arm_hold(db, venue, creds, held=held)
    venue.add_fill(WALLET, 'BNB', 'A', 2.0, 600.0, 'Close Long', venue.now_ms - 1000, 900)
    row['close_fill_qty'] = row['close_job_fill_qty'] = 2.0
    venue.set_position(WALLET, 'BNB', held, 600.0)
    db.job(row['id'])['status'] = 'done'
    age(db, row)
    await loop.process_close_jobs()
    assert db.job(row['id'])['status'] == 'done' and close_orders(venue) == []
    assert venue.szi(WALLET, 'BNB') == held
    assert sids(venue, 'BNB') == ([] if held else [sl])        # really flat: nothing at all is sent


async def test_a_hold_still_open_an_hour_after_its_close_is_alarmed_once_a_day(loop, db, venue, creds, notes,
                                                                             monkeypatch):
    row, _ = arm_hold(db, venue, creds)
    db.users[UID]['hl_private_key_encrypted'] = 'not-a-token'
    monkeypatch.setenv('CLOSE_JOBS_ENABLED', '0')
    db.master_closes[MTID]['received_at'] -= timedelta(minutes=59)
    await loop.process_close_jobs()
    assert not db.errors('HOLD_CLOSE_NOT_DONE')
    db.master_closes[MTID]['received_at'] -= timedelta(minutes=2)
    now = [1000.0]
    monkeypatch.setattr(htl, '_mono', lambda: now[0])
    await loop.process_close_jobs()
    await loop.process_close_jobs()
    assert len(db.errors('HOLD_CLOSE_NOT_DONE')) == 1
    monkeypatch.delenv('CLOSE_JOBS_ENABLED')
    now[0] += 86401
    await loop.process_close_jobs()
    assert len(db.errors('HOLD_CLOSE_NOT_DONE')) == 2
    assert [t for t, _, _ in notes].count('HOLD_CLOSE_NOT_DONE (HL)') == 2


# ---------------------------------------------------------------- one user's two jobs run one after the other
def both_jobs(db, venue, creds, older):
    bnb, _ = arm_hold(db, venue, creds)
    ada, _, _ = arm_ada(db, venue, creds)
    first, second = (ada, bnb) if older == 'ADA' else (bnb, ada)
    db.job(first['id'])['created_at'] -= timedelta(minutes=5)
    return first, second


@pytest.mark.parametrize('older,fault', [('ADA', 'deferred'), ('ADA', 'unresolved'), ('BNB', 'deferred'),
                                         ('BNB', 'unresolved')])
async def test_a_stuck_job_does_not_keep_the_other_coins_job_waiting(older, fault, db, venue, creds, notes,
                                                                     fast_sleep, clog, ro_guard):
    first, second = both_jobs(db, venue, creds, older)
    if fault == 'deferred':
        first['status'] = 'needs_recovery'
    else:
        cloid = hl_orders.make_cloid(hl_orders.Leg.CLOSE, first['id'], int(time.time() * 1000))
        db.job(first['id']).update(pending_cloid=cloid, pending_qty=1.0)
        venue.script('query_order_by_cloid', lambda *a: TimeoutError('unreadable'))
    await htl.HostedTradingLoop(FakePool(db, yields=True)).process_close_jobs()
    assert db.job(second['id'])['status'] == 'done'
    assert venue.szi(WALLET, 'ADA' if older == 'BNB' else 'BNB') == 0
    assert db.job(first['id'])['status'] != 'done'


@pytest.mark.parametrize('older', ['ADA', 'BNB'])
async def test_both_jobs_of_one_user_are_done_in_one_cycle(older, db, venue, creds, notes, fast_sleep, clog,
                                                           ro_guard):
    first, second = both_jobs(db, venue, creds, older)
    await htl.HostedTradingLoop(FakePool(db, yields=True)).process_close_jobs()
    assert [db.job(r['id'])['status'] for r in (first, second)] == ['done', 'done']


async def test_the_late_sweep_gives_a_hold_row_its_job_and_says_so(loop, db, venue, creds):
    row, sl = arm_hold(db, venue, creds, job=False)
    db.add_master_close(MTID, symbol='BNB/USDT', reason='leader_exit')     # it raced the pre-row: no job
    await loop.process_close_jobs()
    assert db.job(row['id'])['status'] == 'done' and venue.szi(WALLET, 'BNB') == 0 and sids(venue, 'BNB') == []
    [error] = db.errors('LATE_ENTRY_AFTER_CLOSE')
    assert error['context'] == {'count': 1}
    await loop.process_close_jobs()
    assert len(db.errors('LATE_ENTRY_AFTER_CLOSE')) == 1
