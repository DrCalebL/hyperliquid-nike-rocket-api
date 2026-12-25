"""
Account access rules (docs/superpowers/specs/2026-12-23-account-billing-consensus.md: 3.1, 3.4, 3.5, 3.8 and the
/api/pay part of 3.2). Real endpoints through TestClient on SQLite; Hyperliquid is tests/fakes/fake_hl.
"""
import sys
import types
from datetime import datetime, timedelta

import pytest
from sqlalchemy import text

from tests.fakes.fake_hl import venue  # noqa: F401  (pytest fixture)
from tests.test_setup_and_broadcast import (MAIN, NEW_KEY, OLD_KEY, add_row, add_user, app, cipher,  # noqa: F401
                                            q, roles, setup, stored)

import follower_endpoints as fe
import follower_models as fm

UNPAID = 'Unpaid invoice - agent paused'
MONTHLY = 'Monthly fee overdue'
RETIRED = 'This endpoint is retired. Trading runs on our servers.'
START_UNPAID = ('Your invoice is overdue, so new trades are paused. They can start again once it is paid. Use the '
                'link in your invoice e-mail, or contact support.')
START_SUSPENDED = 'Your account is suspended. Please contact support.'
SETUP_UNPAID = 'Your key is saved. New trades can start again once your overdue invoice is paid.'
SETUP_SUSPENDED = 'Your key is saved, but your account is suspended. Please contact support.'
OWES = ('This wallet is already used by another Nike Rocket account with an unpaid bill, unbilled profit or an open '
        'trade. Log in to that account, or contact support.')
SUSPENDED = 'This wallet is linked to a suspended account. Please contact support.'


def head(uid=1):
    return {'X-API-Key': 'nk_%d' % uid}


def row(client, uid=1):
    [r] = q(client, 'SELECT * FROM follower_users WHERE id = :i', i=uid)
    return r


# ================================================================ 3.1 retired endpoints
REPORT = {'trade_id': 't1', 'opened_at': '2026-01-01T00:00:00', 'closed_at': '2026-01-02T00:00:00',
          'symbol': 'ADA/USDT', 'side': 'BUY', 'entry_price': 1.0, 'exit_price': 2.0, 'position_size': 10,
          'leverage': 1, 'profit_usd': -99999}
RETIRED_ROUTES = (('post', '/api/report-pnl', {'json': REPORT}),
                  ('get', '/api/latest-signal', {}),
                  ('post', '/api/mark-signal-failed?delivery_id=1&failure_reason=x', {}))


@pytest.mark.parametrize('method, path, extra', RETIRED_ROUTES)
@pytest.mark.parametrize('headers', [head(), {}], ids=['good key', 'no key'])
def test_a_retired_route_is_410_and_changes_nothing(app, method, path, extra, headers):
    add_user(app, current_cycle_profit=50.0, total_profit=70.0, total_trades=3)
    app.session.add(fm.Signal(id=1, signal_id='s', action='BUY', symbol='ADA/USDT', entry_price=1, stop_loss=0.9,
                              take_profit=1.2))
    app.session.add(fm.SignalDelivery(id=1, signal_id=1, user_id=1))
    app.session.commit()
    before = row(app)
    r = getattr(app, method)(path, headers=headers, **extra)
    assert r.status_code == 410 and r.json()['detail'] == RETIRED, r.text
    assert row(app) == before
    assert q(app, 'SELECT COUNT(*) AS n FROM trades') == [{'n': 0}]
    assert q(app, 'SELECT acknowledged, failed FROM signal_deliveries') == [{'acknowledged': 0, 'failed': 0}]


# ================================================================ 3.4 suspension rules
REASONS = (UNPAID, MONTHLY, 'Suspended by admin', None)
DUE = ('overdue', 'later', 'nothing')


def seed_state(client, reason, due):
    """The states of the spec's table. A paused (unpaid) account keeps access; other reasons have it off."""
    kw = dict(suspension_reason=reason, access_granted=reason in (None, UNPAID), agent_active=False,
              suspended_at=None if reason is None else datetime(2026, 1, 1))
    if due != 'nothing':
        kw.update(pending_invoice_id='ch_1', pending_invoice_amount=40.0,
                  invoice_due_date=datetime.utcnow() + timedelta(days=-2 if due == 'overdue' else 3))
    return add_user(client, wallet=MAIN, key=OLD_KEY, **kw)


def expected_block(reason, due):
    if due == 'overdue':
        return 'unpaid'
    return 'suspended' if reason == 'Suspended by admin' else None


@pytest.mark.parametrize('due', DUE)
@pytest.mark.parametrize('reason', REASONS)
def test_setup_matrix(app, cipher, monkeypatch, reason, due):
    monkeypatch.setenv('ENTRY_USER_ALLOWLIST', '*')      # today's words are for open entries
    seed_state(app, reason, due)
    before = row(app)
    roles(app)
    r = setup(app)
    assert r.status_code == 200, r.text
    assert stored(app, cipher) == (NEW_KEY, MAIN)
    after, block = row(app), expected_block(reason, due)
    if block is None:
        assert r.json()['agent_status'] == 'starting' and 'warning' not in r.json()
        assert after['suspension_reason'] is None and after['suspended_at'] is None and after['access_granted'] == 1
    else:
        note = SETUP_UNPAID if block == 'unpaid' else SETUP_SUSPENDED
        assert r.json()['agent_status'] == 'paused' and r.json()['note'] == note and r.json()['warning'] == note
        for col in ('access_granted', 'suspension_reason', 'suspended_at'):
            assert after[col] == before[col], col
    assert after['agent_active'] == before['agent_active']


@pytest.mark.parametrize('due', DUE)
@pytest.mark.parametrize('reason', REASONS)
def test_start_matrix(app, cipher, monkeypatch, reason, due):
    monkeypatch.setenv('ENTRY_USER_ALLOWLIST', '*')
    seed_state(app, reason, due)
    before = row(app)
    r = app.post('/api/start-agent', headers=head())
    assert r.status_code == 200, r.text
    after, block = row(app), expected_block(reason, due)
    if block is None:
        assert r.json()['status'] == 'success' and after['agent_active'] == 1
        assert after['access_granted'] == 1 and after['suspension_reason'] is None and after['suspended_at'] is None
    else:
        message = START_UNPAID if block == 'unpaid' else START_SUSPENDED
        assert r.json() == {'status': 'error', 'message': message, 'agent_active': False, 'agent_configured': True}
        for col in ('agent_active', 'access_granted', 'suspension_reason', 'suspended_at'):
            assert after[col] == before[col], col


@pytest.mark.parametrize('due', DUE)
@pytest.mark.parametrize('reason', REASONS)
def test_verify_matrix_never_writes(app, cipher, reason, due):
    seed_state(app, reason, due)
    before = row(app)
    r = app.get('/api/users/verify', headers=head())
    assert r.status_code == 200, r.text
    access = reason in (None, UNPAID) and due != 'overdue'
    shown = None if access else (reason or (MONTHLY if due == 'overdue' else None))
    assert r.json()['access_granted'] is access
    assert r.json()['suspension_reason'] == shown
    assert row(app) == before


def test_a_hand_suspension_with_no_reason_is_not_lifted(app, cipher):
    add_user(app, wallet=MAIN, key=OLD_KEY, access_granted=False, agent_active=False)
    roles(app)
    r = setup(app)
    assert r.status_code == 200 and r.json()['warning'] == SETUP_SUSPENDED
    assert app.post('/api/start-agent', headers=head()).json()['message'] == START_SUSPENDED
    assert row(app)['access_granted'] == 0 and row(app)['agent_active'] == 0


def test_a_suspension_set_during_the_key_check_is_not_lifted(app, cipher, monkeypatch):
    from sqlalchemy import text
    seed_state(app, MONTHLY, 'nothing')              # on its own, Setup would lift this one
    roles(app)
    real = fe.verify_hl_credentials

    async def slow(*args, **kwargs):
        out = await real(*args, **kwargs)
        with app.session.get_bind().begin() as conn:
            conn.execute(text("UPDATE follower_users SET suspension_reason = 'Suspended by admin' WHERE id = 1"))
        return out
    monkeypatch.setattr(fe, 'verify_hl_credentials', slow)
    r = setup(app)
    assert r.status_code == 200 and r.json()['agent_status'] == 'paused', r.text
    assert stored(app, cipher) == (NEW_KEY, MAIN)
    assert row(app)['access_granted'] == 0 and row(app)['suspension_reason'] == 'Suspended by admin'


def test_an_overdue_customer_with_an_open_trade_renews_the_key(app, cipher, monkeypatch):
    monkeypatch.setenv('ENTRY_USER_ALLOWLIST', '*')
    seed_state(app, UNPAID, 'overdue')
    add_row(app)
    roles(app)
    app.venue.script('query_user_abstraction_state', lambda a: 'unifiedAccount')
    r = setup(app)
    assert r.status_code == 200, r.text
    assert r.json()['warning'] == fe.MSG_MODE_WARNING + ' ' + SETUP_UNPAID
    assert stored(app, cipher) == (NEW_KEY, MAIN)


PAY_FIRST = ('Please pay your open invoice before changing wallets. Renewing the key for the same wallet still '
             'works. If you cannot pay it, contact support.')
NEW_WALLET = '0x' + 'ef' * 20


@pytest.mark.parametrize('due, code', [('overdue', 403), ('later', 200), ('nothing', 200)])
def test_an_overdue_customer_cannot_move_to_another_wallet(app, cipher, due, code):
    seed_state(app, None, due)
    roles(app, agent_for=NEW_WALLET)
    r = setup(app, wallet=NEW_WALLET)
    assert r.status_code == code, r.text
    if code == 403:
        assert r.json()['detail'] == PAY_FIRST and stored(app, cipher) == (OLD_KEY, MAIN)
    else:
        assert stored(app, cipher) == (NEW_KEY, NEW_WALLET)


def test_an_invoice_that_falls_due_during_the_check_stops_the_wallet_change(app, cipher):
    seed_state(app, None, 'later')
    roles(app, agent_for=NEW_WALLET)

    def overdue(address):
        with app.engine.begin() as c:
            c.execute(text('UPDATE follower_users SET invoice_due_date = :d WHERE id = 1'),
                      {'d': '2020-01-01 00:00:00.000000'})
        return 'disabled'
    app.venue.script('query_user_abstraction_state', overdue)
    r = setup(app, wallet=NEW_WALLET)
    assert r.status_code == 403 and r.json()['detail'] == PAY_FIRST, r.text
    assert stored(app, cipher) == (OLD_KEY, MAIN)


def test_start_without_a_key_points_to_setup_without_the_key_in_the_address(app):
    add_user(app)
    assert app.post('/api/start-agent', headers=head()).json()['redirect'] == '/setup'


# ================================================================ 3.5 a second account on the same wallet
OTHERS = {
    'pending invoice': (dict(pending_invoice_id='ch_9'), False, OWES),
    'unbilled profit': (dict(current_cycle_profit=12.0), False, OWES),
    'open trade': (dict(), True, OWES),
    'suspended by hand': (dict(access_granted=False, suspension_reason='Suspended by admin'), False, SUSPENDED),
    'paid or waived': (dict(total_fees_paid=40.0), False, None),
    'in loss': (dict(current_cycle_profit=-12.0), False, None),
    'team with profit': (dict(fee_tier='team', current_cycle_profit=500.0), False, None),
    'billing reason, nothing pending': (dict(access_granted=False, suspension_reason=MONTHLY), False, None),
}


@pytest.mark.parametrize('case', OTHERS)
def test_another_account_on_the_wallet(app, cipher, case):
    kw, open_row, refusal = OTHERS[case]
    add_user(app, uid=2, wallet=MAIN, key=OLD_KEY, **kw)
    if open_row:
        add_row(app, uid=2)
    add_user(app)
    roles(app)
    r = setup(app)
    if refusal is None:
        assert r.status_code == 200, r.text
    else:
        assert r.status_code == 403 and r.json()['detail'] == refusal, r.text
        assert '@' not in r.text and '$' not in r.text
        assert stored(app, cipher)[0] is None


def test_the_debt_behind_a_clean_account_is_found(app, cipher):
    add_user(app, uid=2, wallet=MAIN, key=OLD_KEY)
    add_user(app, uid=3, wallet=MAIN, key=OLD_KEY, pending_invoice_id='ch_9')
    add_user(app)
    roles(app)
    assert setup(app).status_code == 403


# ================================================================ 3.8 error and log reads
class Db:
    def __init__(self):
        self.connects, self.params = 0, []

    def module(self):
        db = self

        class Cursor:
            def execute(self, sql, params):
                db.params.append(params)

            def fetchall(self):
                return []

            def close(self):
                pass

        def connect(url):
            db.connects += 1
            return types.SimpleNamespace(cursor=Cursor, close=lambda: None)

        return types.SimpleNamespace(connect=connect)


@pytest.mark.parametrize('path', ['/api/my-errors', '/api/agent-logs'])
def test_error_and_log_reads_check_the_key(app, monkeypatch, path):
    add_user(app)
    db = Db()
    monkeypatch.setitem(sys.modules, 'psycopg2', db.module())
    for key in ('system', '7', 'unknown'):
        assert app.get(path, headers={'X-API-Key': key}).status_code == 404, key
    assert db.connects == 0
    assert app.get(path, headers=head()).json()['status'] == 'success'
    assert db.connects == 1 and db.params[0][0] == 'nk_1'


# ================================================================ 3.2 /api/pay makes no charge
def test_pay_creates_no_charge(app, monkeypatch):
    import requests
    sent = []
    monkeypatch.setattr(requests, 'post', lambda *a, **k: sent.append((a, k)))
    add_user(app, pending_invoice_amount=40.0)
    r = app.get('/api/pay/nk_1')
    assert r.status_code == 200, r.text
    assert r.json() == {'message': 'Your invoice is not ready yet. Please contact support.', 'amount': 40.0}
    assert sent == []


# ================================================================ entries switched off: the answers say so
# The same ENTRY_USER_ALLOWLIST check the trading loop makes (blank = nobody)
CLOSED_START = ('Trading agent started. New trades are not open for your account yet. We enter no new trade for you until we '
                'open them.')
ALLOWLISTS = ((None, False), ('', False), ('  ', False), ('2,other@example.com', False), ('*', True),
              ('1', True), ('7, U1@Example.com', True))


def set_allowlist(monkeypatch, raw):
    if raw is None:
        monkeypatch.delenv('ENTRY_USER_ALLOWLIST', raising=False)
    else:
        monkeypatch.setenv('ENTRY_USER_ALLOWLIST', raw)


@pytest.mark.parametrize('raw, opened', ALLOWLISTS)
def test_agent_status_says_whether_entries_are_open(app, cipher, monkeypatch, raw, opened):
    set_allowlist(monkeypatch, raw)
    add_user(app, wallet=MAIN, key=OLD_KEY)
    body = app.get('/api/agent-status', headers=head()).json()
    assert body['entries_open'] is opened
    assert set(body) == {'agent_configured', 'agent_active', 'agent_started_at', 'agent_last_poll', 'access_granted',
                         'email', 'api_wallet_expires_at', 'days_remaining', 'expired', 'entries_open',
                         'entries_blocked_by_expiry', 'start_blocked'}
    assert 'other@example.com' not in str(body)


def test_agent_status_of_an_unconfigured_user_has_the_field_too(app, monkeypatch):
    set_allowlist(monkeypatch, '*')
    add_user(app)
    assert app.get('/api/agent-status', headers=head()).json()['entries_open'] is True


def test_a_failing_allowlist_check_reads_as_closed(app, cipher, monkeypatch):
    set_allowlist(monkeypatch, '*')
    add_user(app, wallet=MAIN, key=OLD_KEY)

    def boom(*a):
        raise RuntimeError('no')
    monkeypatch.setattr(fe.hold_guard, 'user_allowed', boom)
    r = app.get('/api/agent-status', headers=head())
    assert r.status_code == 200 and r.json()['entries_open'] is False


@pytest.mark.parametrize('raw, opened', ((None, False), ('*', True)))
def test_start_and_setup_answer_truthfully(app, cipher, monkeypatch, raw, opened):
    set_allowlist(monkeypatch, raw)
    add_user(app, wallet=MAIN, key=OLD_KEY)
    r = app.post('/api/start-agent', headers=head()).json()
    assert r['entries_open'] is opened
    assert r['message'] == ('Trading agent started' if opened else CLOSED_START)
    roles(app)
    r = setup(app).json()
    assert r['entries_open'] is opened
    assert r['note'] == 'Your key is saved. Open your dashboard and press Start.'


# ================================================================ unpaid and expiry words while entries are closed
CLOSED = 'New trades are not open for your account yet. We enter no new trade for you until we open them.'
NEUTRAL = 'Paying clears the bill. You can then press Start.'
PROMISES = ('start again', 'resume trading', 'to Resume', 'stop executing', 'executing trades', 'To resume')


def promises(text):
    return [p for p in PROMISES if p in text]


def test_unpaid_replies_promise_nothing_while_entries_are_closed(app, cipher, monkeypatch):
    set_allowlist(monkeypatch, None)
    seed_state(app, None, 'overdue')
    start = app.post('/api/start-agent', headers=head()).json()['message']
    roles(app)
    note = setup(app).json()['note']
    assert start == ('Your invoice is overdue. ' + NEUTRAL + ' Use the link in your invoice e-mail, or contact '
                     'support. ' + CLOSED)
    assert note == 'Your key is saved. ' + NEUTRAL + ' ' + CLOSED


def stub_asyncpg(monkeypatch):
    """The gate venv has no asyncpg (as tests/test_payment_webhook.py does)."""
    asyncpg = types.ModuleType('asyncpg')
    asyncpg.Pool = object
    monkeypatch.setitem(sys.modules, 'asyncpg', sys.modules.get('asyncpg') or asyncpg)


@pytest.fixture
def mails(monkeypatch):
    stub_asyncpg(monkeypatch)
    import billing_service_30day as bs
    sent = []
    monkeypatch.setattr(bs, 'RESEND_API_KEY', 'test')
    monkeypatch.setattr(bs.requests, 'post',
                        lambda url, **kw: sent.append(kw['json']['html']) or types.SimpleNamespace(status_code=200))
    service = bs.BillingServiceV2(None)

    def send(user_id=1, email='u1@example.com'):
        sent.clear()
        service._send_suspension_email(email, 'nk_1', 40.0, 'https://pay.example', user_id)
        service._send_payment_confirmation_email(email, 'nk_1', 40.0, user_id, settled=True)
        return [' '.join(h.split()) for h in sent]
    return send


@pytest.mark.parametrize('raw', [None, '2'])
def test_billing_mails_promise_nothing_while_entries_are_closed(mails, monkeypatch, raw):
    set_allowlist(monkeypatch, raw)
    suspended, paid = mails()
    assert NEUTRAL in suspended and 'Your bill is cleared. You can press Start on your dashboard.' in paid
    assert 'Paying clears the bill' not in paid             # they have just paid
    for html in (suspended, paid):
        assert promises(html) == [] and CLOSED in html


@pytest.mark.parametrize('raw', ['*', '1', 'u1@example.com'])
def test_billing_mails_keep_their_words_while_entries_are_open(mails, monkeypatch, raw):
    set_allowlist(monkeypatch, raw)
    suspended, paid = mails()
    assert 'Pay now to resume trading immediately.' in suspended and 'to Resume' in suspended
    assert 'New trades can start again.' in paid and CLOSED not in suspended + paid


def test_billing_mails_read_a_failing_check_as_closed(mails, monkeypatch):
    set_allowlist(monkeypatch, '*')

    def boom(*a):
        raise RuntimeError('no')
    monkeypatch.setattr(fe.hold_guard, 'user_allowed', boom)
    assert all(CLOSED in html for html in mails())


@pytest.mark.parametrize('raw, opened', [(None, False), ('*', True)])
def test_expiry_mails_do_not_claim_trading_while_entries_are_closed(monkeypatch, raw, opened):
    stub_asyncpg(monkeypatch)
    import api_expiry_service as ex
    set_allowlist(monkeypatch, raw)
    for html in (ex._follower_expiry_email_html(3, '2026-01-01', 'u1@example.com', 1),
                 ex._follower_expired_email_html('u1@example.com', 1)):
        html = ' '.join(html.split())
        assert (CLOSED in html) is not opened
        assert bool(promises(html)) is opened


# ================================================================ the key-expiry answers: open trade, 8-day entry rule
OPEN_TRADE = 'You have an open trade. After the key expires we cannot manage or close it for you until you renew.'
OPEN_TRADE_EXPIRED = 'Your key has expired, so we cannot manage or close your open trade until you renew.'


class ExpiryConn:
    """What check_follower_expiry asks of asyncpg: one user row, and the real open_positions SQL on SQLite."""

    def __init__(self, days, statuses=(), other=(), fail=False):
        import sqlite3
        self.db = sqlite3.connect(':memory:')
        self.db.execute('CREATE TABLE open_positions (user_id INTEGER, status TEXT)')
        self.db.executemany('INSERT INTO open_positions VALUES (?, ?)',
                            [(1, s) for s in statuses] + [(2, s) for s in other])
        self.days, self.fail, self.updates = days, fail, []

    async def fetch(self, sql, *args):
        return [dict(id=1, email='u1@example.com', api_expiry_last_reminder_days=None, agent_active=True,
                     api_wallet_expires_at=datetime.utcnow() + timedelta(days=self.days, hours=1))]

    async def fetchval(self, sql, *args):
        if self.fail:
            raise RuntimeError('database fell over')
        import re
        rows = self.db.execute(re.sub(r'\$(\d+)', r'?\1', sql), args).fetchall()
        return rows[0][0] if rows else None

    async def execute(self, sql, *args):
        self.updates.append((' '.join(sql.split()), args))


def expiry_run(monkeypatch, conn, raw='*'):
    import asyncio
    stub_asyncpg(monkeypatch)
    import api_expiry_service as ex
    set_allowlist(monkeypatch, raw)
    sent = []

    async def send(to, subject, html):
        sent.append((to, ' '.join(html.split())))
        return True
    monkeypatch.setattr(ex, '_send_email', send)
    asyncio.run(ex.check_follower_expiry(conn))
    return [html for to, html in sent if to == 'u1@example.com']


@pytest.mark.parametrize('days', [3, -2], ids=['expiring', 'expired'])
@pytest.mark.parametrize('raw', [None, '*'], ids=['entries closed', 'entries open'])
@pytest.mark.parametrize('statuses, other, told', [
    (('open',), (), True), (('needs_recovery',), (), True), (('closed', 'open'), (), True),
    ((), (), False), (('closed', 'needs_review'), (), False), ((), ('open', 'needs_recovery'), False)])
def test_expiry_mails_name_an_open_trade(monkeypatch, days, raw, statuses, other, told):
    [html] = expiry_run(monkeypatch, ExpiryConn(days, statuses, other), raw)
    said, other_mail = (OPEN_TRADE_EXPIRED, OPEN_TRADE) if days < 0 else (OPEN_TRADE, OPEN_TRADE_EXPIRED)
    assert html.count(said) == (1 if told else 0) and other_mail not in html
    assert (CLOSED in html) is (raw is None)


@pytest.mark.parametrize('days', [3, -2], ids=['expiring', 'expired'])
def test_a_failing_open_trade_lookup_stops_neither_the_mail_nor_the_deactivation(monkeypatch, caplog, days):
    conn = ExpiryConn(days, ('open',), fail=True)
    with caplog.at_level('WARNING'):
        [html] = expiry_run(monkeypatch, conn)
    assert OPEN_TRADE not in html and OPEN_TRADE_EXPIRED not in html and 'API wallet' in html
    [(statement, args)] = conn.updates
    if days < 0:
        assert 'agent_active = false' in statement and args == (1,)
    else:
        assert 'api_expiry_last_reminder_days = $1' in statement and args == (30, 1)
    assert any('open trade' in r.getMessage() and r.levelname == 'WARNING' for r in caplog.records)
    assert 'database fell over' not in caplog.text


@pytest.mark.parametrize('left, blocked', [
    (None, False), (timedelta(days=8, hours=1), False), (timedelta(days=7, hours=23), True),
    (timedelta(hours=1), True), (timedelta(days=-2), True)])
@pytest.mark.parametrize('aware', [False, True])
def test_agent_status_says_when_the_key_is_too_close_to_expiry_for_a_new_trade(app, cipher, monkeypatch, left,
                                                                               blocked, aware):
    """The loop's own rule and number (hosted_trading_loop.ENTRY_MIN_KEY_DAYS)."""
    import hosted_trading_loop as loop
    from datetime import timezone
    assert loop.T1_PLAN.min_key_days == loop.ENTRY_MIN_KEY_DAYS == 8
    set_allowlist(monkeypatch, '*')
    now = datetime.now(timezone.utc) if aware else datetime.utcnow()
    add_user(app, wallet=MAIN, key=OLD_KEY, api_wallet_expires_at=None if left is None else now + left)
    assert app.get('/api/agent-status', headers=head()).json()['entries_blocked_by_expiry'] is blocked
    monkeypatch.setattr(loop, 'ENTRY_MIN_KEY_DAYS', 30)
    if left is not None:
        assert app.get('/api/agent-status', headers=head()).json()['entries_blocked_by_expiry'] is True


def test_agent_status_of_an_unconfigured_user_is_not_blocked_by_expiry(app, monkeypatch):
    add_user(app)
    assert app.get('/api/agent-status', headers=head()).json()['entries_blocked_by_expiry'] is False
