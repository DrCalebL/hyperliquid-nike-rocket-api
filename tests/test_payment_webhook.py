"""
Payments, the Coinbase webhook, waive, overdue, invoice failure, links and CSV keys
(docs/superpowers/specs/2026-12-23-account-billing-consensus.md: 3.2, 3.3, 3.9). This file is byte-identical in both
follower repos. asyncpg and main are stubbed; the billing service's real SQL runs on SQLite through a small adapter.
"""
import ast
import asyncio
import hashlib
import hmac
import json
import re
import sqlite3
import sys
import threading
import types
from datetime import datetime, timedelta, timezone

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

try:
    from tests.fakes import fake_hl  # noqa: F401  (installs the SDK stubs where the repo needs them)
except ImportError:
    pass

SECRET = 'whsec_test'
UNPAID = 'Unpaid invoice - agent paused'
MONTHLY = 'Monthly fee overdue'
URLS = ('/api/billing/webhook/coinbase', '/api/payments/webhook')
DATE_COLUMNS = ('billing_cycle_start', 'invoice_due_date', 'invoice_created_at', 'created_at', 'suspended_at',
                'api_wallet_expires_at')
TABLES = (
    'CREATE TABLE IF NOT EXISTS error_logs (id INTEGER PRIMARY KEY, api_key TEXT, error_type TEXT, '
    'error_message TEXT, context TEXT, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)',
    'CREATE TABLE billing_cycles (id INTEGER PRIMARY KEY, user_id INTEGER, cycle_start TIMESTAMP, '
    'cycle_end TIMESTAMP, cycle_number INTEGER, total_profit FLOAT, total_trades INTEGER, fee_tier TEXT, '
    'fee_percentage FLOAT, fee_amount FLOAT, invoice_id TEXT, invoice_status TEXT, invoice_created_at TIMESTAMP, '
    'invoice_paid_at TIMESTAMP, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)',
    'CREATE TABLE billing_invoices (id INTEGER PRIMARY KEY, user_id INTEGER, billing_cycle_id INTEGER, '
    'coinbase_charge_id TEXT, coinbase_charge_code TEXT, hosted_url TEXT, amount_usd FLOAT, profit_amount FLOAT, '
    "fee_tier TEXT, fee_percentage FLOAT, cycle_start TIMESTAMP, cycle_end TIMESTAMP, expires_at TIMESTAMP, "
    "status TEXT DEFAULT 'pending', paid_at TIMESTAMP, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)")


def _value(v):
    return v.isoformat(' ') if isinstance(v, datetime) else v


def _record(cursor, row):
    out = {}
    for (name, *_), v in zip(cursor.description, row):
        out[name] = datetime.fromisoformat(v) if name in DATE_COLUMNS and isinstance(v, str) else v
    return out


class Conn:
    """The asyncpg calls the billing service makes, on one SQLite connection."""

    def __init__(self, db):
        self.db = db

    def _run(self, sql, args):
        if self.db.fail_on and self.db.fail_on in sql:
            self.db.fail_on = None
            raise RuntimeError('database fell over')
        sql = re.sub(r'\$(\d+)', r'?\1', sql).replace('FOR UPDATE', '').replace('NOW()', 'CURRENT_TIMESTAMP')
        sql = sql.replace('::int', '')
        return self.db.raw.execute(sql, [_value(a) for a in args])

    async def execute(self, sql, *args):
        cur = self._run(sql, args)
        return '%s %d' % (sql.split()[0].upper(), max(cur.rowcount, 0))

    async def fetch(self, sql, *args):
        cur = self._run(sql, args)
        rows = [_record(cur, r) for r in cur.fetchall()]
        if self.db.after_fetch:
            hook, self.db.after_fetch = self.db.after_fetch, None
            hook()
        return rows

    async def fetchrow(self, sql, *args):
        cur = self._run(sql, args)
        rows = cur.fetchall()
        return _record(cur, rows[0]) if rows else None

    async def fetchval(self, sql, *args):
        rows = self._run(sql, args).fetchall()
        return rows[0][0] if rows else None

    def transaction(self):
        db, raw = self.db, self.db.raw

        class Tx:
            async def __aenter__(self):
                raw.execute('BEGIN')

            async def __aexit__(tx, kind, value, trace):
                if not kind and db.fail_commit:
                    db.fail_commit = False
                    raw.execute('ROLLBACK')
                    raise RuntimeError('commit failed')
                raw.execute('ROLLBACK' if kind else 'COMMIT')

        return Tx()


class Pool:
    def __init__(self, path):
        self.raw = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.fail_on = None
        self.fail_commit = False
        self.after_fetch = None
        self.locked = False                 # True: another process holds the advisory lock
        self.raw.create_function('pg_try_advisory_xact_lock', 2, lambda kind, user: 0 if self.locked else 1)

    def acquire(self):
        pool = self

        class Acquire:
            async def __aenter__(self):
                return Conn(pool)

            async def __aexit__(self, *exc):
                return False

        return Acquire()

    async def close(self):
        pass


@pytest.fixture
def env(monkeypatch, tmp_path):
    asyncpg = types.ModuleType('asyncpg')
    asyncpg.Pool = Pool
    monkeypatch.setitem(sys.modules, 'asyncpg', sys.modules.get('asyncpg') or asyncpg)

    import billing_endpoints_30day as be
    import billing_service_30day as bs
    import follower_endpoints as fe
    import follower_models as fm

    path = str(tmp_path / 'pay.db')
    engine = create_engine('sqlite:///' + path, connect_args={'check_same_thread': False, 'timeout': 2})
    fm.Base.metadata.create_all(engine)
    with engine.begin() as c:
        for ddl in TABLES:
            c.execute(text(ddl))
    Session = sessionmaker(bind=engine)

    def get_db():
        s = Session()
        try:
            yield s
        finally:
            s.close()

    e = types.SimpleNamespace(engine=engine, pool=Pool(path), be=be, bs=bs, fe=fe, fm=fm, Session=Session,
                              mails=[], real_confirmation=bs.BillingServiceV2._send_payment_confirmation_email,
                              real_suspension=bs.BillingServiceV2._send_suspension_email)

    async def get_db_pool():
        return e.pool

    main = types.ModuleType('main')
    main.get_db_pool = get_db_pool
    monkeypatch.setitem(sys.modules, 'main', main)
    monkeypatch.setattr(be, 'COINBASE_WEBHOOK_SECRET', SECRET)
    monkeypatch.setattr(fe, 'COINBASE_WEBHOOK_SECRET', SECRET, raising=False)
    monkeypatch.setattr(bs.BillingServiceV2, '_send_payment_confirmation_email',
                        lambda self, email, key, amount, user_id=None, **kw: e.mails.append(('paid', amount)))
    monkeypatch.setattr(bs.BillingServiceV2, '_send_suspension_email',
                        lambda self, *a: e.mails.append(('suspended',)))
    app = FastAPI()
    app.include_router(fe.router)
    app.include_router(be.router)
    app.dependency_overrides[fe.get_db] = get_db
    e.client = TestClient(app, raise_server_exceptions=False)
    yield e
    e.pool.raw.close()
    engine.dispose()


def sql(e, statement, **params):
    with e.engine.begin() as c:
        result = c.execute(text(statement), params)
        return [dict(r._mapping) for r in result] if result.returns_rows else None


def add_user(e, uid=1, charge='ch_1', **kw):
    values = dict(pending_invoice_id=charge, pending_invoice_amount=40.0 if charge else 0.0, agent_active=False,
                  invoice_due_date=datetime.utcnow() - timedelta(days=1) if charge else None,
                  access_granted=True, suspension_reason=UNPAID, suspended_at=datetime(2026, 1, 1))
    values.update(kw)
    with e.Session() as s:
        s.add(e.fm.User(id=uid, api_key='nk_%d' % uid, email='u%d@example.com' % uid, **values))
        s.commit()


def add_invoice(e, uid=1, charge='ch_1', status='pending', amount=40.0, created=None):
    sql(e, 'INSERT INTO billing_cycles (user_id, invoice_id) VALUES (:u, :c)', u=uid, c=charge)
    sql(e, 'INSERT INTO billing_invoices (user_id, coinbase_charge_id, amount_usd, status, created_at) '
           'VALUES (:u, :c, :a, :s, :t)', u=uid, c=charge, a=amount, s=status,
        t=(created or datetime.utcnow() - timedelta(days=8)).isoformat(' '))


def user(e, uid=1):
    [row] = sql(e, 'SELECT * FROM follower_users WHERE id = :u', u=uid)
    return row


def statuses(e, charge='ch_1'):
    [i] = sql(e, 'SELECT status FROM billing_invoices WHERE coinbase_charge_id = :c', c=charge)
    [c] = sql(e, 'SELECT invoice_status FROM billing_cycles WHERE invoice_id = :c', c=charge)
    return i['status'], c['invoice_status']


def body(kind='charge:confirmed', charge='ch_1'):
    return json.dumps({'event': {'type': kind, 'data': {'id': charge, 'metadata': {'user_id': '1'}}}}).encode()


def sign(payload, secret=SECRET):
    return hmac.new(secret.encode(), payload, hashlib.sha256).hexdigest()


def post(e, url=URLS[0], payload=None, signature=None):
    payload = body() if payload is None else payload
    headers = {'X-CC-Webhook-Signature': sign(payload) if signature is None else signature}
    return e.client.post(url, content=payload, headers=headers)


def service(e):
    return e.bs.BillingServiceV2(e.pool)


# ================================================================ 3.2 the webhook
@pytest.mark.parametrize('url', URLS)
def test_no_secret_is_503_and_changes_nothing(env, monkeypatch, url):
    monkeypatch.setattr(env.be, 'COINBASE_WEBHOOK_SECRET', '')
    monkeypatch.setattr(env.fe, 'COINBASE_WEBHOOK_SECRET', '', raising=False)
    add_user(env)
    add_invoice(env)
    before = user(env)
    r = post(env, url)
    assert r.status_code == 503 and r.json()['detail'] == 'Webhook not configured', r.text
    assert user(env) == before and statuses(env) == ('pending', None)
    assert env.be.verify_coinbase_signature(body(), sign(body(), '')) is False


@pytest.mark.parametrize('url', URLS)
@pytest.mark.parametrize('signature', ['0' * 64, '', b'\xe9\xe9'], ids=['wrong', 'missing', 'not ascii'])
def test_a_bad_signature_is_401_and_changes_nothing(env, url, signature):
    add_user(env)
    add_invoice(env)
    before = user(env)
    assert post(env, url, signature=signature).status_code == 401
    assert user(env) == before and statuses(env) == ('pending', None)


@pytest.mark.parametrize('url', URLS)
def test_odd_spacing_with_a_correct_signature_pays(env, url):
    add_user(env)
    add_invoice(env)
    payload = b'{ "event":{"type" :"charge:confirmed",\n  "data":{"id": "ch_1"}}  }'
    assert post(env, url, payload).status_code == 200
    assert statuses(env) == ('paid', 'paid') and user(env)['pending_invoice_id'] is None


@pytest.mark.parametrize('payload', [b'[1]', b'not json', b'{"event": 1}', b'{"event": {"data": []}}', b'{}'])
def test_a_body_of_the_wrong_shape_is_400(env, payload):
    assert post(env, payload=payload).status_code == 400


@pytest.mark.parametrize('reason, lifted', [(UNPAID, True), (MONTHLY, True), ('Suspended by admin', False)])
def test_payment_lifts_billing_suspensions_only(env, reason, lifted):
    add_user(env, suspension_reason=reason, access_granted=False)
    add_invoice(env)
    assert post(env).status_code == 200
    row = user(env)
    assert row['pending_invoice_id'] is None and row['pending_invoice_amount'] == 0 and row['invoice_due_date'] is None
    assert row['total_fees_paid'] == 40.0 and env.mails == [('paid', 40.0)]
    assert row['agent_active'] == (1 if reason == UNPAID else 0)
    if lifted:
        assert (row['access_granted'], row['suspension_reason'], row['suspended_at']) == (1, None, None)
    else:
        assert row['access_granted'] == 0 and row['suspension_reason'] == reason and row['suspended_at']


@pytest.mark.parametrize('second', URLS, ids=['same url', 'other url'])
def test_the_same_event_twice_counts_one_fee_and_one_mail(env, second):
    add_user(env)
    add_invoice(env)
    assert post(env, URLS[0]).status_code == 200
    assert post(env, second).status_code == 200
    assert user(env)['total_fees_paid'] == 40.0 and env.mails == [('paid', 40.0)]


@pytest.mark.parametrize('step', ['UPDATE billing_cycles', 'total_fees_paid', 'pending_invoice_id = NULL'])
def test_a_failure_between_steps_rolls_all_back_and_the_retry_completes(env, step):
    add_user(env)
    add_invoice(env)
    before = user(env)
    env.pool.fail_on = step
    assert post(env).status_code == 500
    assert user(env) == before and statuses(env) == ('pending', None) and env.mails == []
    assert post(env).status_code == 200
    assert statuses(env) == ('paid', 'paid') and user(env)['total_fees_paid'] == 40.0
    assert user(env)['pending_invoice_id'] is None


def test_a_paid_invoice_still_locked_is_healed_without_a_second_fee(env):
    add_user(env, total_fees_paid=40.0)
    add_invoice(env, status='paid')
    assert post(env).status_code == 200
    assert user(env)['pending_invoice_id'] is None and user(env)['access_granted'] == 1
    assert user(env)['total_fees_paid'] == 40.0 and env.mails == []


def test_paying_an_old_waived_charge_leaves_the_newer_one(env):
    add_user(env, charge='ch_2')
    add_invoice(env, charge='ch_1', status='waived')
    add_invoice(env, charge='ch_2')
    assert post(env).status_code == 200
    row = user(env)
    assert row['pending_invoice_id'] == 'ch_2' and row['suspension_reason'] == UNPAID
    assert row['total_fees_paid'] == 40.0 and statuses(env, 'ch_2') == ('pending', None)
    [log] = sql(env, "SELECT context FROM error_logs WHERE error_type = 'PAYMENT_NOT_MATCHED'")
    assert json.loads(log['context']) == {'user_id': 1, 'charge_id': 'ch_1'}


@pytest.mark.parametrize('status', ['overdue', 'paid'])
def test_an_expired_event_does_not_change_an_overdue_or_paid_invoice(env, status):
    add_user(env)
    add_invoice(env, status=status)
    assert post(env, payload=body('charge:expired')).status_code == 200
    assert statuses(env) == (status, None)


def test_expired_then_confirmed_is_restored(env):
    add_user(env)
    add_invoice(env)
    assert post(env, payload=body('charge:expired')).status_code == 200
    assert statuses(env) == ('expired', 'overdue')
    assert post(env).status_code == 200
    assert statuses(env) == ('paid', 'paid') and user(env)['agent_active'] == 1


# ================================================================ 3.3 overdue, waive, invoice failure
def test_the_overdue_job_does_not_pause_a_user_who_paid_after_the_list_was_read(env):
    add_user(env, suspension_reason=None, suspended_at=None, agent_active=True)
    add_invoice(env)
    env.pool.after_fetch = lambda: sql(env, 'UPDATE follower_users SET pending_invoice_id = NULL')
    result = asyncio.run(service(env).check_overdue_invoices())
    assert result['agents_paused'] == 0 and env.mails == []
    assert user(env)['agent_active'] == 1 and user(env)['suspension_reason'] is None
    assert statuses(env) == ('pending', None)


def test_the_overdue_job_pauses_an_unpaid_user(env):
    add_user(env, suspension_reason=None, suspended_at=None, agent_active=True)
    add_invoice(env)
    assert asyncio.run(service(env).check_overdue_invoices())['agents_paused'] == 1
    assert user(env)['suspension_reason'] == UNPAID and statuses(env) == ('overdue', None)


@pytest.mark.parametrize('reason', [UNPAID, MONTHLY])
def test_waive_clears_the_lock_and_marks_both_waived(env, reason):
    add_user(env, suspension_reason=reason, access_granted=False)
    add_invoice(env, status='overdue')
    assert asyncio.run(service(env).waive_invoice(1)) is True
    row = user(env)
    assert row['pending_invoice_id'] is None and row['invoice_due_date'] is None
    assert (row['access_granted'], row['suspension_reason'], row['suspended_at']) == (1, None, None)
    assert statuses(env) == ('waived', 'waived') and (row['total_fees_paid'] or 0) == 0


def test_waive_with_nothing_pending_changes_nothing(env):
    add_user(env, charge=None)
    before = user(env)
    assert asyncio.run(service(env).waive_invoice(1)) is False
    assert user(env) == before


def test_no_invoice_means_no_cycle_row_and_nothing_changes(env, monkeypatch):
    monkeypatch.setattr(env.bs, 'COINBASE_API_KEY', '')
    add_user(env, charge=None, suspension_reason=None, fee_tier='standard', next_cycle_fee_tier='vip',
             current_cycle_profit=100.0, current_cycle_trades=3,
             billing_cycle_start=datetime.utcnow() - timedelta(days=31))
    before = user(env)
    result = asyncio.run(service(env).check_all_cycles())
    assert result['errors'] == 1
    assert sql(env, 'SELECT COUNT(*) AS n FROM billing_cycles') == [{'n': 0}]
    assert user(env) == before


def test_the_coinbase_payload_carries_no_api_key(env, monkeypatch):
    sent = []

    def fake_post(url, json=None, **kw):
        sent.append(json)
        data = {'id': 'ch_9', 'hosted_url': 'https://pay.example/x', 'code': 'C', 'expires_at': '2027-01-01T00:00:00Z'}
        return types.SimpleNamespace(status_code=201, json=lambda: {'data': data}, text='')

    monkeypatch.setattr(env.bs, 'COINBASE_API_KEY', 'cc_test')
    monkeypatch.setattr(env.bs, 'RESEND_API_KEY', '')
    monkeypatch.setattr(env.bs.requests, 'post', fake_post)
    add_user(env, charge=None, suspension_reason=None, current_cycle_profit=100.0,
             billing_cycle_start=datetime.utcnow() - timedelta(days=31))
    assert asyncio.run(service(env).check_all_cycles())['invoices_generated'] == 1
    [payload] = sent
    assert 'nk_' not in json.dumps(payload)
    assert payload['redirect_url'].endswith('/dashboard?payment=success')
    assert payload['cancel_url'].endswith('/dashboard?payment=canceled')


def test_the_billing_reasons_are_the_models(env):
    assert ast.literal_eval(env.bs.BillingServiceV2.BILLING_REASONS_SQL) == env.fm.BILLING_REASONS


# ================================================================ 3.9 links and CSV
def test_mails_carry_the_key_in_the_fragment(env, monkeypatch):
    import email_service
    sent = []

    def fake_post(url, json=None, **kw):
        sent.append(json)
        return types.SimpleNamespace(status_code=200, json=lambda: {'id': '1'}, text='')

    monkeypatch.setattr(env.bs.BillingServiceV2, '_send_payment_confirmation_email', env.real_confirmation)
    monkeypatch.setattr(env.bs.BillingServiceV2, '_send_suspension_email', env.real_suspension)
    monkeypatch.setattr(env.bs, 'RESEND_API_KEY', 're_test')
    monkeypatch.setattr(email_service, 'RESEND_API_KEY', 're_test')
    monkeypatch.setattr(env.bs.requests, 'post', fake_post)          # the one requests module of both files
    billing = env.bs.BillingServiceV2(None)
    billing._send_invoice_email('a@example.com', 'nk_abc', 1.0, 10.0, 'standard', 'c', 'https://pay.example')
    billing._send_suspension_email('a@example.com', 'nk_abc', 1.0, 'https://pay.example')
    billing._send_payment_confirmation_email('a@example.com', 'nk_abc', 1.0)
    email_service.send_welcome_email('a@example.com', 'nk_abc')
    email_service.send_api_key_resend_email('a@example.com', 'nk_abc')
    assert len(sent) == 5
    for mail in sent:
        everything = json.dumps(mail)
        assert '#key=nk_abc' in everything and '?key=' not in everything


class CsvDb:
    async def fetchrow(self, sql_, key):
        return {'id': 1, 'email': 'u1@example.com', 'fee_tier': 'standard'} if key == 'nk_1' else None

    async def fetch(self, *a):
        return []

    async def close(self):
        pass


@pytest.mark.parametrize('path', ['/api/portfolio/trades/monthly-csv?year=2026&month=1',
                                  '/api/portfolio/trades/yearly-csv?year=2026'])
def test_csv_takes_the_key_from_the_header_or_the_address(env, monkeypatch, path):
    import portfolio_api

    async def connect(url):
        return CsvDb()

    monkeypatch.setattr(portfolio_api, 'asyncpg', types.SimpleNamespace(connect=connect))
    app = FastAPI()
    app.include_router(portfolio_api.router)
    client = TestClient(app)
    assert client.get(path, headers={'X-API-Key': 'nk_1'}).status_code == 200
    assert client.get(path + '&key=nk_1').status_code == 200
    r = client.get(path)
    assert r.status_code == 401 and r.json()['detail'] == 'API key required'


# ================================================================ the end of a cycle
def coinbase(env, monkeypatch, during=None):
    """A stubbed Coinbase; `during` runs while the charge is being made. Returns the calls (their threads)."""
    calls = []

    def fake_post(url, **kw):
        calls.append(threading.current_thread())
        if during:
            during()
        data = {'id': 'c%d' % len(calls), 'hosted_url': 'h', 'code': 'k', 'expires_at': '2027-01-01T00:00:00Z'}
        return types.SimpleNamespace(status_code=201, json=lambda: {'data': data}, text='')

    monkeypatch.setattr(env.bs, 'COINBASE_API_KEY', 'cc_test')
    monkeypatch.setattr(env.bs.requests, 'post', fake_post)
    monkeypatch.setattr(env.bs.BillingServiceV2, '_send_invoice_email',
                        lambda self, *a: env.mails.append(('invoice', a[2])))
    return calls


def cycle_due(env, profit=400.0, **kw):
    add_user(env, charge=None, suspension_reason=None, suspended_at=None, agent_active=True, current_cycle_profit=profit,
             current_cycle_trades=3, billing_cycle_start=datetime.utcnow() - timedelta(days=31), **kw)


def cycles(env):
    return asyncio.run(service(env).check_all_cycles())


def stored_money(env):
    return (sql(env, 'SELECT coinbase_charge_id, amount_usd FROM billing_invoices'),
            sql(env, 'SELECT total_profit, fee_amount FROM billing_cycles'))


def test_a_second_run_over_the_same_list_bills_nothing(env, monkeypatch):
    coinbase(env, monkeypatch)
    cycle_due(env)

    def other_process():
        t = threading.Thread(target=cycles, args=(env,))
        t.start()
        t.join()

    env.pool.after_fetch = other_process
    result = cycles(env)
    assert result['skipped'] == 1 and result['invoices_generated'] == 0 and result['errors'] == 0
    assert stored_money(env)[0] == [{'coinbase_charge_id': 'c1', 'amount_usd': 40.0}]
    assert env.mails == [('invoice', 40.0)] and user(env)['pending_invoice_id'] == 'c1'


def test_a_user_locked_by_another_run_is_skipped(env, monkeypatch):
    calls = coinbase(env, monkeypatch)
    cycle_due(env)
    env.pool.locked = True
    before = user(env)
    assert cycles(env)['skipped'] == 1
    assert calls == [] and stored_money(env) == ([], []) and user(env) == before


@pytest.mark.parametrize('change', ["pending_invoice_id = 'ch_x'", 'access_granted = 0',
                                    "billing_cycle_start = '2030-01-01 00:00:00'"])
def test_a_user_changed_since_the_list_was_read_is_skipped(env, monkeypatch, change):
    calls = coinbase(env, monkeypatch)
    cycle_due(env)
    env.pool.after_fetch = lambda: env.pool.raw.execute('UPDATE follower_users SET ' + change)
    assert cycles(env)['skipped'] == 1
    assert calls == [] and stored_money(env) == ([], [])


def test_the_fee_comes_from_the_profit_read_under_the_lock(env, monkeypatch):
    coinbase(env, monkeypatch)
    cycle_due(env)
    env.pool.after_fetch = lambda: env.pool.raw.execute('UPDATE follower_users SET current_cycle_profit = 1000')
    cycles(env)
    assert stored_money(env)[1] == [{'total_profit': 1000.0, 'fee_amount': 100.0}]
    assert user(env)['current_cycle_profit'] == 0


@pytest.mark.parametrize('added', [600.0, -50.0])
def test_profit_added_during_the_coinbase_call_stays_for_the_next_cycle(env, monkeypatch, added):
    calls = coinbase(env, monkeypatch, during=lambda: env.pool.raw.execute(
        'UPDATE follower_users SET current_cycle_profit = current_cycle_profit + ?, '
        'current_cycle_trades = current_cycle_trades + 1', (added,)))
    cycle_due(env)
    assert cycles(env)['invoices_generated'] == 1
    assert user(env)['current_cycle_profit'] == added and user(env)['current_cycle_trades'] == 1
    assert calls[0] is not threading.main_thread()


def test_float_noise_is_not_carried_over(env, monkeypatch):
    coinbase(env, monkeypatch, during=lambda: env.pool.raw.execute(
        'UPDATE follower_users SET current_cycle_profit = current_cycle_profit - 0.0000000001'))
    cycle_due(env)
    cycles(env)
    assert user(env)['current_cycle_profit'] == 0


@pytest.mark.parametrize('fault', ['update', 'commit'])
def test_a_cycle_that_does_not_commit_sends_no_mail_and_stores_nothing(env, monkeypatch, fault):
    coinbase(env, monkeypatch)
    cycle_due(env, next_cycle_fee_tier='vip')
    before = user(env)
    if fault == 'update':
        env.pool.fail_on = 'pending_invoice_id = $'
    else:
        env.pool.fail_commit = True
    assert cycles(env)['errors'] == 1
    assert env.mails == [] and stored_money(env) == ([], []) and user(env) == before


def test_a_cycle_update_that_matches_no_row_rolls_back(env, monkeypatch):
    coinbase(env, monkeypatch, during=lambda: env.pool.raw.execute(
        "UPDATE follower_users SET billing_cycle_start = '2030-01-01 00:00:00'"))
    cycle_due(env)
    assert cycles(env)['errors'] == 1
    assert env.mails == [] and stored_money(env) == ([], [])


def test_a_failing_invoice_mail_undoes_nothing(env, monkeypatch):
    coinbase(env, monkeypatch)

    def broken(self, *a):
        raise OSError('mail down')

    monkeypatch.setattr(env.bs.BillingServiceV2, '_send_invoice_email', broken)
    cycle_due(env)
    result = cycles(env)
    assert result['invoices_generated'] == 1 and result['errors'] == 0
    assert user(env)['pending_invoice_id'] == 'c1' and stored_money(env)[0]


def test_a_fee_under_a_cent_is_no_invoice(env, monkeypatch):
    calls = coinbase(env, monkeypatch)
    cycle_due(env, profit=0.04)
    assert cycles(env)['cycles_renewed'] == 1
    assert calls == [] and user(env)['pending_invoice_id'] is None and user(env)['current_cycle_profit'] == 0
    assert sql(env, 'SELECT invoice_status, fee_amount FROM billing_cycles') == [
        {'invoice_status': 'waived', 'fee_amount': 0.0}]


# ================================================================ a paid charge we do not know
@pytest.mark.parametrize('metadata, shown', [({'user_id': '7'}, '7'), ({'user_id': 7}, '7'),
                                             ({'user_id': 'x' * 500}, 'x' * 100), ({'user_id': ['7']}, None),
                                             ({'user_id': True}, None), ('7', None), (None, None)])
def test_a_paid_unknown_charge_is_recorded(env, caplog, metadata, shown):
    payload = json.dumps({'event': {'type': 'charge:confirmed',
                                    'data': {'id': 'ch_none', 'metadata': metadata}}}).encode()
    caplog.set_level('INFO')
    r = post(env, payload=payload)
    assert r.status_code == 200
    [log] = sql(env, "SELECT context FROM error_logs WHERE error_type = 'PAYMENT_NOT_MATCHED'")
    assert json.loads(log['context']) == {'user_id': shown, 'charge_id': 'ch_none'}
    assert 'Payment processed' not in caplog.text


def test_an_expired_unknown_charge_is_not_recorded(env):
    assert post(env, payload=body('charge:expired', 'ch_none')).status_code == 200
    assert sql(env, 'SELECT COUNT(*) AS n FROM error_logs') == [{'n': 0}]


def test_an_expired_event_is_one_transaction(env):
    add_user(env)
    add_invoice(env)
    env.pool.fail_on = 'UPDATE billing_cycles'
    assert post(env, payload=body('charge:expired')).status_code == 500
    assert statuses(env) == ('pending', None)
    assert post(env, payload=body('charge:expired')).status_code == 200
    assert statuses(env) == ('expired', 'overdue')


# ================================================================ Stop stays Stop
def overdue_run(env):
    return asyncio.run(service(env).check_overdue_invoices())


def stop(env):
    assert env.client.post('/api/stop-agent', headers={'X-API-Key': 'nk_1'}).status_code == 200


def running_overdue(env):
    add_user(env, suspension_reason=None, suspended_at=None, agent_active=True)
    add_invoice(env)


def settle(env, how):
    if how == 'pay':
        assert post(env).status_code == 200
    else:
        assert asyncio.run(service(env).waive_invoice(1)) is True


@pytest.mark.parametrize('how', ['pay', 'waive'])
@pytest.mark.parametrize('stopped', ['never', 'before the pause', 'after the pause'])
def test_settling_switches_trading_on_only_for_a_customer_who_did_not_stop(env, how, stopped):
    running_overdue(env)
    if stopped == 'before the pause':
        stop(env)
    assert overdue_run(env)['agents_paused'] == 1
    assert user(env)['suspension_reason'] == (MONTHLY if stopped == 'before the pause' else UNPAID)
    if stopped == 'after the pause':
        stop(env)
        assert user(env)['suspension_reason'] == MONTHLY and user(env)['agent_active'] == 0
    settle(env, how)
    row = user(env)
    assert row['agent_active'] == (1 if stopped == 'never' else 0)
    assert row['suspension_reason'] is None and row['access_granted'] == 1


def test_stop_keeps_a_suspension_set_by_hand(env):
    add_user(env, suspension_reason='Chargeback', access_granted=False, agent_active=True)
    stop(env)
    assert user(env)['suspension_reason'] == 'Chargeback' and user(env)['agent_active'] == 0


def test_the_overdue_job_leaves_a_user_suspended_by_hand_meanwhile(env):
    running_overdue(env)
    env.pool.after_fetch = lambda: env.pool.raw.execute(
        "UPDATE follower_users SET access_granted = 0, agent_active = 0, suspension_reason = 'Chargeback'")
    assert overdue_run(env)['agents_paused'] == 0 and env.mails == []
    assert user(env)['suspension_reason'] == 'Chargeback' and statuses(env) == ('pending', None)


def test_a_second_overdue_pass_still_knows_that_we_paused_the_agent(env):
    running_overdue(env)
    assert overdue_run(env)['agents_paused'] == 1
    sql(env, "UPDATE billing_invoices SET status = 'pending'")      # a run beside this one still lists the invoice
    assert overdue_run(env)['agents_paused'] == 1
    assert user(env)['suspension_reason'] == UNPAID
    settle(env, 'pay')
    assert user(env)['agent_active'] == 1


def test_the_pause_and_the_overdue_invoice_are_saved_together(env):
    running_overdue(env)
    env.pool.fail_on = 'UPDATE billing_invoices'
    with pytest.raises(Exception):
        overdue_run(env)
    assert user(env)['suspension_reason'] is None and user(env)['agent_active'] == 1 and env.mails == []
    assert statuses(env) == ('pending', None)


def test_a_tier_set_by_the_admin_during_the_coinbase_call_is_not_wiped(env, monkeypatch):
    coinbase(env, monkeypatch, during=lambda: env.pool.raw.execute(
        "UPDATE follower_users SET fee_tier = 'team', next_cycle_fee_tier = NULL"))
    cycle_due(env, next_cycle_fee_tier='vip')
    cycles(env)
    assert user(env)['fee_tier'] == 'team'


# ================================================================ the receipt says only what is true
RECEIPT_CLOSED = 'New trades are not open for your account yet. We enter no new trade for you until we open them.'
RECEIPT_NEUTRAL = 'We received your payment of $40.00. Thank you.'
RECEIPT_SUSPENDED = 'Your bill is cleared. Your account is suspended. Please contact support.'
RECEIPT_EXPIRED = 'Your bill is cleared. Your Hyperliquid key has expired. Renew it at '


@pytest.fixture
def receipt(env, monkeypatch):
    sent = []
    monkeypatch.setattr(env.bs.BillingServiceV2, '_send_payment_confirmation_email', env.real_confirmation)
    monkeypatch.setattr(env.bs, 'RESEND_API_KEY', 're_test')
    monkeypatch.setattr(env.bs.requests, 'post', lambda url, json=None, **kw: sent.append(
        ' '.join(json['html'].split())) or types.SimpleNamespace(status_code=200))

    def pay(raw='*'):
        if raw is None:
            monkeypatch.delenv('ENTRY_USER_ALLOWLIST', raising=False)
        else:
            monkeypatch.setenv('ENTRY_USER_ALLOWLIST', raw)
        assert post(env).status_code == 200
        [html] = sent
        assert '/dashboard#key=nk_1' in html
        return html
    return pay


@pytest.mark.parametrize('raw, line', [
    ('*', 'New trades can start again. If you had stopped your agent yourself, press Start on your dashboard.'),
    (None, 'Your bill is cleared. You can press Start on your dashboard. ' + RECEIPT_CLOSED)])
def test_the_receipt_for_the_pending_invoice_says_it_is_cleared(env, receipt, raw, line):
    add_user(env, api_wallet_expires_at=datetime.utcnow() + timedelta(days=30))
    add_invoice(env)
    html = receipt(raw)
    assert line in html and RECEIPT_NEUTRAL not in html


@pytest.mark.parametrize('raw', ['*', None])
def test_the_receipt_for_another_charge_promises_nothing(env, receipt, raw):
    add_user(env, charge='ch_2')
    add_invoice(env, charge='ch_1', status='waived')
    add_invoice(env, charge='ch_2')
    html = receipt(raw)
    assert user(env)['pending_invoice_id'] == 'ch_2'
    assert RECEIPT_NEUTRAL in html
    for words in ('cleared', 'press Start', 'start again', 'Happy Trading', RECEIPT_CLOSED):
        assert words not in html


@pytest.mark.parametrize('raw', ['*', None])
@pytest.mark.parametrize('expires', [datetime(2026, 1, 1), datetime(2026, 1, 1, tzinfo=timezone.utc)],
                         ids=['naive', 'aware'])
def test_the_receipt_of_an_expired_key_says_renew_not_press_start(env, receipt, raw, expires):
    add_user(env, api_wallet_expires_at=expires)
    add_invoice(env)
    html = receipt(raw)
    assert RECEIPT_EXPIRED in html and '/setup"' in html
    assert 'press Start' not in html and 'start again' not in html and 'Happy Trading' not in html
    assert (RECEIPT_CLOSED in html) is (raw is None)


def test_a_key_with_no_expiry_date_is_not_called_expired(env, receipt):
    add_user(env, api_wallet_expires_at=None)
    add_invoice(env)
    assert 'New trades can start again.' in receipt('*')


@pytest.mark.parametrize('raw', ['*', None])
def test_the_receipt_of_a_customer_suspended_by_hand_says_contact_support(env, receipt, raw):
    add_user(env, access_granted=False, suspension_reason='Admin: abuse',
             api_wallet_expires_at=datetime(2026, 1, 1))
    add_invoice(env)
    html = receipt(raw)
    assert user(env)['access_granted'] == 0 and user(env)['pending_invoice_id'] is None
    assert RECEIPT_SUSPENDED in html
    for words in ('press Start', 'start again', 'Happy Trading', '/setup', RECEIPT_CLOSED):
        assert words not in html


def test_a_receipt_whose_state_cannot_be_read_is_neutral_and_the_payment_stands(env, receipt, caplog):
    add_user(env)
    add_invoice(env)
    env.pool.fail_on = 'SELECT access_granted, api_wallet_expires_at'
    html = receipt('*')
    assert RECEIPT_NEUTRAL in html and 'press Start' not in html and 'cleared' not in html
    row = user(env)
    assert row['pending_invoice_id'] is None and row['total_fees_paid'] == 40.0 and statuses(env)[0] == 'paid'
    assert env.pool.fail_on is None                             # the read was reached


def test_the_receipt_takes_the_settled_state_from_the_webhook(env, monkeypatch):
    seen = []
    monkeypatch.setattr(env.bs.BillingServiceV2, '_send_payment_confirmation_email',
                        lambda self, email, key, amount, user_id=None, **kw: seen.append(kw))
    add_user(env)
    add_invoice(env)
    assert post(env).status_code == 200
    assert seen == [{'settled': True, 'blocked': None, 'key_days': None}]


@pytest.mark.parametrize('raw', ['*', None])
@pytest.mark.parametrize('left, when', [(timedelta(days=7, hours=23), 'in 7 days'), (timedelta(days=5, hours=1), 'in 5 days'),
                                        (timedelta(days=1, hours=1), 'in 1 day'), (timedelta(hours=1), 'today')])
def test_the_receipt_of_a_key_inside_the_no_entry_window_says_renew(env, receipt, raw, left, when):
    add_user(env, api_wallet_expires_at=datetime.utcnow() + left)
    add_invoice(env)
    html = receipt(raw)
    assert ('Your bill is cleared. Your Hyperliquid key expires %s. Renew it at ' % when) in html
    assert '/setup</a>: we enter no new trade until you do.' in html
    for words in ('start again', 'press Start', 'Happy Trading', 'has expired'):
        assert words not in html
    assert (RECEIPT_CLOSED in html) is (raw is None)


def test_the_no_entry_window_of_the_receipt_is_the_loops_number(env, receipt, monkeypatch):
    import hosted_trading_loop as loop
    assert loop.ENTRY_MIN_KEY_DAYS == 8
    add_user(env, api_wallet_expires_at=datetime.utcnow() + timedelta(days=8, hours=1))
    add_invoice(env)
    monkeypatch.setattr(loop, 'ENTRY_MIN_KEY_DAYS', 9)
    assert 'Your Hyperliquid key expires in 8 days.' in receipt('*')


def test_a_key_outside_the_no_entry_window_keeps_the_usual_receipt(env, receipt):
    add_user(env, api_wallet_expires_at=datetime.utcnow() + timedelta(days=8, hours=1))
    add_invoice(env)
    html = receipt('*')
    assert 'New trades can start again.' in html and 'key expires' not in html
