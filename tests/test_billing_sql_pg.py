"""
The billing statements against a real Postgres: what the SQLite adapter of test_payment_webhook.py cannot prove
(parameter types, FOR UPDATE, RETURNING under read committed). OUTSIDE the gate list; run once before a release:

    TEST_DATABASE_URL=postgresql://... pytest tests/test_billing_sql_pg.py      # asyncpg 0.29.0

Use a THROWAWAY database, never production. Each test works in its own schema and drops it afterwards.
"""
import asyncio
import os
import threading
import time
import types
import uuid
from datetime import datetime, timedelta

import pytest
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

try:
    from tests.fakes import fake_hl  # noqa: F401  (installs the SDK stubs where the repo needs them)
except ImportError:
    pass

import follower_models as fm

URL = os.getenv('TEST_DATABASE_URL')
pytestmark = pytest.mark.skipif(not URL, reason='TEST_DATABASE_URL not set')

UNPAID = 'Unpaid invoice - agent paused'
TABLES = (
    'CREATE TABLE billing_cycles (id SERIAL PRIMARY KEY, user_id INTEGER NOT NULL, cycle_start TIMESTAMP, '
    'cycle_end TIMESTAMP, cycle_number INTEGER DEFAULT 1, total_profit NUMERIC(20,8) DEFAULT 0, '
    "total_trades INTEGER DEFAULT 0, fee_tier VARCHAR(20) DEFAULT 'standard', fee_percentage NUMERIC(5,4) DEFAULT 0, "
    'fee_amount NUMERIC(20,8) DEFAULT 0, invoice_id TEXT, invoice_status VARCHAR(20), invoice_created_at TIMESTAMP, '
    'invoice_paid_at TIMESTAMP, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)',
    'CREATE TABLE billing_invoices (id SERIAL PRIMARY KEY, user_id INTEGER NOT NULL, billing_cycle_id INTEGER, '
    'coinbase_charge_id TEXT, coinbase_charge_code TEXT, hosted_url TEXT, amount_usd NUMERIC(20,8) DEFAULT 0, '
    'profit_amount NUMERIC(20,8) DEFAULT 0, fee_tier VARCHAR(20), fee_percentage NUMERIC(5,4) DEFAULT 0, '
    "cycle_start TIMESTAMP, cycle_end TIMESTAMP, expires_at TIMESTAMP, status VARCHAR(20) DEFAULT 'pending', "
    'paid_at TIMESTAMP, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)',
    'CREATE TABLE error_logs (id SERIAL PRIMARY KEY, api_key TEXT, error_type TEXT, error_message TEXT, '
    'context TEXT, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)')


@pytest.fixture
async def pool():
    import asyncpg
    schema = 'bill_test_' + uuid.uuid4().hex[:12]
    admin = await asyncpg.connect(URL)
    await admin.execute('CREATE SCHEMA %s' % schema)
    pool = await asyncpg.create_pool(URL, min_size=2, max_size=6, server_settings={'search_path': schema})
    try:
        async with pool.acquire() as conn:
            await conn.execute(str(CreateTable(fm.User.__table__).compile(dialect=postgresql.dialect())))
            for ddl in TABLES:
                await conn.execute(ddl)
        yield pool
    finally:
        await pool.close()
        await admin.execute('DROP SCHEMA %s CASCADE' % schema)
        await admin.close()


@pytest.fixture
def billing(pool, monkeypatch):
    import billing_service_30day as bs
    service = bs.BillingServiceV2(pool)
    service.mails = []
    monkeypatch.setattr(service, '_send_payment_confirmation_email', lambda *a: service.mails.append('paid'))
    monkeypatch.setattr(service, '_send_suspension_email', lambda *a: service.mails.append('suspended'))
    return service


async def seed(pool, reason=UNPAID, status='pending'):
    """A user with one pending invoice 'ch_1', past due."""
    now = datetime.utcnow()
    async with pool.acquire() as conn:
        uid = await conn.fetchval(
            "INSERT INTO follower_users (api_key, email, access_granted, agent_active, suspension_reason, "
            "suspended_at, pending_invoice_id, pending_invoice_amount, invoice_due_date) "
            "VALUES ('nk_t', 't@example.com', $1, $2, $3, $4, 'ch_1', 40, $5) RETURNING id",
            reason is None, reason is None, reason, None if reason is None else now, now - timedelta(days=1))
        await conn.execute("INSERT INTO billing_cycles (user_id, invoice_id) VALUES ($1, 'ch_1')", uid)
        await conn.execute("INSERT INTO billing_invoices (user_id, coinbase_charge_id, amount_usd, status, "
                           "created_at) VALUES ($1, 'ch_1', 40, $2, $3)", uid, status, now - timedelta(days=8))
    return uid


async def state(pool, uid):
    async with pool.acquire() as conn:
        user = await conn.fetchrow('SELECT * FROM follower_users WHERE id = $1', uid)
        invoice = await conn.fetchval("SELECT status FROM billing_invoices WHERE coinbase_charge_id = 'ch_1'")
        cycle = await conn.fetchval("SELECT invoice_status FROM billing_cycles WHERE invoice_id = 'ch_1'")
    return user, invoice, cycle


async def test_payment(pool, billing):
    uid = await seed(pool)
    assert await billing.process_webhook_payment('ch_1', 'charge:confirmed') is True
    user, invoice, cycle = await state(pool, uid)
    assert (invoice, cycle) == ('paid', 'paid')
    assert user['pending_invoice_id'] is None and user['access_granted'] is True and user['agent_active'] is True
    assert user['suspension_reason'] is None and user['suspended_at'] is None
    assert user['total_fees_paid'] == 40.0 and billing.mails == ['paid']


async def test_two_payments_at_the_same_time_count_one_fee(pool, billing):
    uid = await seed(pool)
    got = await asyncio.gather(billing.process_webhook_payment('ch_1', 'charge:confirmed'),
                               billing.process_webhook_payment('ch_1', 'charge:completed'))
    assert got == [True, True]
    user, invoice, _ = await state(pool, uid)
    assert invoice == 'paid' and user['total_fees_paid'] == 40.0 and billing.mails == ['paid']


async def test_waive(pool, billing):
    uid = await seed(pool, reason='Monthly fee overdue', status='overdue')
    assert await billing.waive_invoice(uid) is True
    user, invoice, cycle = await state(pool, uid)
    assert (invoice, cycle) == ('waived', 'waived')
    assert user['pending_invoice_id'] is None and user['access_granted'] is True and user['suspension_reason'] is None
    assert await billing.waive_invoice(uid) is False


async def test_overdue(pool, billing):
    uid = await seed(pool, reason=None)
    assert (await billing.check_overdue_invoices())['agents_paused'] == 1
    user, invoice, _ = await state(pool, uid)
    assert user['agent_active'] is False and user['suspension_reason'] == UNPAID and invoice == 'overdue'
    assert billing.mails == ['suspended']


async def test_failed_invoice(pool, billing):
    uid = await seed(pool)
    assert await billing.process_webhook_payment('ch_1', 'charge:expired') is True
    user, invoice, cycle = await state(pool, uid)
    assert (invoice, cycle) == ('expired', 'overdue') and user['pending_invoice_id'] == 'ch_1'
    await billing.process_webhook_payment('ch_1', 'charge:confirmed')
    assert await billing.process_webhook_payment('ch_1', 'charge:failed') is True
    assert (await state(pool, uid))[1:] == ('paid', 'paid')


# ================================================================ the end of a cycle
def coinbase(billing, monkeypatch, seconds=0.0):
    """A stubbed Coinbase that takes `seconds`. Returns (event set once it is called, mails)."""
    import billing_service_30day as bs
    called = threading.Event()

    def fake_post(url, **kw):
        called.set()
        time.sleep(seconds)
        data = {'id': 'c_new', 'hosted_url': 'h', 'code': 'k', 'expires_at': '2027-01-01T00:00:00Z'}
        return types.SimpleNamespace(status_code=201, json=lambda: {'data': data}, text='')

    monkeypatch.setattr(bs, 'COINBASE_API_KEY', 'cc_test')
    monkeypatch.setattr(bs.requests, 'post', fake_post)
    monkeypatch.setattr(billing, '_send_invoice_email', lambda *a: billing.mails.append('invoice'))
    return called


async def cycle_due(pool):
    async with pool.acquire() as conn:
        return await conn.fetchval(
            "INSERT INTO follower_users (api_key, email, access_granted, fee_tier, current_cycle_profit, "
            "current_cycle_trades, billing_cycle_start) VALUES ('nk_t', 't@example.com', true, 'standard', 400, 3, $1) "
            "RETURNING id", datetime.utcnow() - timedelta(days=31))


async def counts(pool):
    async with pool.acquire() as conn:
        return (await conn.fetchval('SELECT COUNT(*) FROM billing_cycles'),
                await conn.fetchval('SELECT COUNT(*) FROM billing_invoices'))


async def test_two_runs_at_the_same_time_bill_once(pool, billing, monkeypatch):
    await cycle_due(pool)
    coinbase(billing, monkeypatch, 0.5)
    got = await asyncio.gather(billing.check_all_cycles(), billing.check_all_cycles())
    assert sum(r['invoices_generated'] for r in got) == 1 and sum(r['errors'] for r in got) == 0
    assert await counts(pool) == (1, 1) and billing.mails == ['invoice']


async def test_profit_added_during_a_slow_call_is_not_blocked_and_stays(pool, billing, monkeypatch):
    uid = await cycle_due(pool)
    called = coinbase(billing, monkeypatch, 3.0)
    running = asyncio.ensure_future(billing.check_all_cycles())
    assert await asyncio.to_thread(called.wait, 10)
    async with pool.acquire() as conn:
        await asyncio.wait_for(conn.execute(
            'UPDATE follower_users SET current_cycle_profit = current_cycle_profit + 600, '
            'current_cycle_trades = current_cycle_trades + 1 WHERE id = $1', uid), 1.5)
    assert not running.done()
    assert (await running)['invoices_generated'] == 1
    async with pool.acquire() as conn:
        user = await conn.fetchrow('SELECT * FROM follower_users WHERE id = $1', uid)
    assert user['current_cycle_profit'] == 600 and user['current_cycle_trades'] == 1
    assert user['pending_invoice_amount'] == 40


async def test_a_failed_commit_sends_no_mail_and_stores_nothing(pool, billing, monkeypatch):
    uid = await cycle_due(pool)
    coinbase(billing, monkeypatch)
    async with pool.acquire() as conn:
        await conn.execute("CREATE FUNCTION boom() RETURNS trigger LANGUAGE plpgsql AS "
                           "$$ BEGIN RAISE EXCEPTION 'commit refused'; END $$")
        await conn.execute('CREATE CONSTRAINT TRIGGER boom AFTER UPDATE ON follower_users DEFERRABLE INITIALLY '
                           'DEFERRED FOR EACH ROW WHEN (NEW.pending_invoice_id IS NOT NULL) EXECUTE FUNCTION boom()')
    assert (await billing.check_all_cycles())['errors'] == 1
    assert await counts(pool) == (0, 0) and billing.mails == []
    async with pool.acquire() as conn:
        user = await conn.fetchrow('SELECT * FROM follower_users WHERE id = $1', uid)
    assert user['current_cycle_profit'] == 400 and user['pending_invoice_id'] is None
