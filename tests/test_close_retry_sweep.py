"""
Parity 1.7: CLOSE jobs. A client that cannot be built is retried (only a missing stored key ends the job); an exception
inside a job counts an attempt; a late sweep gives a job to a row of an already closed trade that has none.
"""
import time

import pytest
from cryptography.fernet import Fernet

from tests.fakes.fake_close import CloseDB
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_pool import FakePool
from tests.test_entry_kill_recovery import make_signal, make_user
from tests.test_master_close import arm, clog, close_orders, loop, mutations, ro_guard, wallet  # noqa: F401

import hosted_trading_loop as htl


@pytest.fixture
def db():
    return CloseDB()


async def test_a_client_that_cannot_be_built_is_retried_then_closes(loop, db, venue, creds, notes, monkeypatch):
    row, _, _, _ = arm(db, venue, creds)
    real, fails = htl.Exchange, [ConnectionError('reset'), TimeoutError('read timed out')]

    def build(*a, **kw):
        if fails:
            raise fails.pop(0)
        return real(*a, **kw)
    monkeypatch.setattr(htl, 'Exchange', build)
    for _ in range(2):
        await loop.process_close_jobs()
        assert db.job(row['id'])['status'] == 'pending' and close_orders(venue) == []
    assert len([t for t, _, _ in notes if t == 'CLOSE_CLIENT_UNAVAILABLE (HL)']) == 1
    await loop.process_close_jobs()
    assert db.job(row['id'])['status'] == 'done' and venue.szi(wallet(7), 'ADA') == 0.0


async def test_a_missing_key_ends_the_job_with_an_alarm(loop, db, venue, creds, notes):
    row, _, _, _ = arm(db, venue, creds)
    db.users[7]['hl_private_key_encrypted'] = None
    await loop.process_close_jobs()
    assert db.job(row['id'])['status'] == 'failed' and close_orders(venue) == []
    assert db.errors('CLOSE_JOB_FAILED')


async def test_a_key_that_cannot_be_decrypted_waits_and_closes_once_it_can(loop, db, venue, creds, notes):
    """A wrong service encryption key would hit every customer at once: the job must not end."""
    row, sl, _, _ = arm(db, venue, creds)
    good = db.users[7]['hl_private_key_encrypted']
    db.users[7]['hl_private_key_encrypted'] = Fernet(Fernet.generate_key()).encrypt(b'k').decode()
    for _ in range(3):
        await loop.process_close_jobs()
    job = db.job(row['id'])
    assert (job['status'], job['attempts']) == ('pending', 0) and close_orders(venue) == []
    assert sl in [o['oid'] for o in venue.orders(wallet(7))]
    assert [(t, lvl) for t, lvl, _ in notes] == [('CLOSE_CLIENT_UNAVAILABLE (HL)', 'error')]
    db.users[7]['hl_private_key_encrypted'] = good
    await loop.process_close_jobs()
    assert db.job(row['id'])['status'] == 'done' and venue.szi(wallet(7), 'ADA') == 0.0


async def test_a_key_still_unreadable_after_24_h_expires_the_job(loop, db, venue, creds, notes):
    row, _, _, _ = arm(db, venue, creds, job_age_s=25 * 3600)
    db.users[7]['hl_private_key_encrypted'] = 'not-a-token'
    await loop.process_close_jobs()
    assert db.job(row['id'])['status'] == 'expired' and close_orders(venue) == []
    assert db.errors('CLOSE_JOB_EXPIRED')


@pytest.mark.parametrize('status', ['pending', 'deferred'])
async def test_an_exception_before_any_order_keeps_the_job_and_counts_nothing(status, loop, db, venue, creds, monkeypatch):
    row, _, _, _ = arm(db, venue, creds, job_status=status)

    async def boom(job):
        raise RuntimeError('boom')
    monkeypatch.setattr(loop, '_execute_close_body', boom)
    for _ in range(2):
        await loop.process_close_jobs()
        job = db.job(row['id'])
        assert (job['status'], job['attempts']) == (status, 0) and 'RuntimeError' in job['last_error']


# ---------------------------------------------------------------- the late sweep
async def test_a_close_that_raced_the_pre_row_gets_a_job_next_cycle(loop, db, venue, creds, notes):
    """The endpoint committed the CLOSE after the pre-row's master_closes read and before its commit: it saw no row."""
    user, signal = make_user(db, creds), make_signal(db)
    mid = '%032x' % 77
    db.signals[1]['master_trade_id'] = mid

    def race(when, kind, sql):
        if when == 'after' and sql.startswith('/* hle:pre_row */') and mid not in db.master_closes:
            db.add_master_close(mid)
    db.hook = race
    assert await loop.execute_trade(user, signal) is True
    db.hook = None
    [row] = db.positions.values()
    assert venue.szi(wallet(7), 'ADA') > 0 and db.close_jobs == {}
    await loop.process_close_jobs()
    assert db.job(row['id'])['status'] == 'done' and venue.szi(wallet(7), 'ADA') == 0.0


async def test_the_sweep_adds_one_job_and_never_reopens_a_done_one(loop, db, venue, creds):
    row, _, _, mid = arm(db, venue, creds)
    signal = db.add_signal('sig-v2')
    signal['master_trade_id'] = mid
    db.close_jobs.clear()
    venue.script('cancel', lambda *a: {'status': 'ok', 'response': {'data': {'statuses': [{'error': 'Rate limited'}]}}})
    await loop.process_close_jobs()
    db.job(row['id'])['attempts'] = 3
    await loop.process_close_jobs()
    assert list(db.close_jobs) == [row['id']] and db.job(row['id'])['attempts'] == 3   # the sweep left it as it was
    db.job(row['id'])['status'] = 'done'
    await loop.process_close_jobs()
    assert db.job(row['id'])['status'] == 'done' and list(db.close_jobs) == [row['id']]


async def test_the_sweep_is_off_with_the_kill_switch(loop, db, venue, creds, monkeypatch):
    _, _, _, mid = arm(db, venue, creds)
    db.add_signal('sig-v2')['master_trade_id'] = mid
    db.close_jobs.clear()
    monkeypatch.setenv('CLOSE_JOBS_ENABLED', '0')
    await loop.process_close_jobs()
    assert db.close_jobs == {}


async def test_a_failing_sweep_does_not_stop_the_jobs(loop, db, venue, creds):
    row, _, _, _ = arm(db, venue, creds)
    db.fail_next.append(('t1c:sweep', RuntimeError('db down')))
    await loop.process_close_jobs()
    assert db.job(row['id'])['status'] == 'done' and venue.szi(wallet(7), 'ADA') == 0.0


# ---------------------------------------------------------------- wave 3 T3: "counted" is judged by OUR entry's size
def sold_row(db, venue, creds, entry_filled, held):
    """A 600 row whose CLOSE fills already count 600; our entry really filled `entry_filled`, `held` is on the coin."""
    venue.now_ms = int(time.time() * 1000)
    row, sl, tp, _ = arm(db, venue, creds, qty=600.0, venue_qty=held)
    db.positions[row['id']].update(close_fill_qty=600.0, entry_order_id='501')
    venue.add_fill(wallet(7), 'ADA', 'B', entry_filled, 0.5, 'Open Long', venue.now_ms - 2000, 501)
    venue.add_fill(wallet(7), 'ADA', 'A', 600.0, 0.5, 'Close Long', venue.now_ms - 1000, 502, entry_filled)
    return row, sl, tp


async def test_a_counted_row_whose_entry_filled_more_sells_the_rest_before_the_sl_goes(loop, db, venue, creds):
    row, sl, tp = sold_row(db, venue, creds, entry_filled=1000.0, held=400.0)
    await loop.process_close_jobs()
    assert venue.szi(wallet(7), 'ADA') == 0.0 and db.job(row['id'])['status'] == 'done'
    [sale] = close_orders(venue)
    assert sale[3] == 400.0
    names = [(n, a) for n, a in mutations(venue)]
    assert names.index(('order', sale)) < names.index(('cancel', (wallet(7), 'ADA', sl)))


async def test_a_counted_row_that_is_the_whole_share_is_done_and_the_customers_units_stay(loop, db, venue, creds):
    row, _, _ = sold_row(db, venue, creds, entry_filled=600.0, held=400.0)
    await loop.process_close_jobs()
    assert db.job(row['id'])['status'] == 'done' and close_orders(venue) == []
    assert venue.szi(wallet(7), 'ADA') == 400.0 and venue.orders(wallet(7)) == []


async def test_a_counted_row_with_unreadable_fills_waits_with_its_sl(loop, db, venue, creds):
    row, sl, tp = sold_row(db, venue, creds, entry_filled=1000.0, held=400.0)
    venue.script('user_fills_by_time', lambda *a: TimeoutError('read timed out'))
    await loop.process_close_jobs()
    assert db.job(row['id'])['status'] == 'pending' and mutations(venue) == []
    assert {o['oid'] for o in venue.orders(wallet(7))} == {sl, tp}
