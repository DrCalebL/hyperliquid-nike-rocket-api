"""
Wave 3 T11: POST /api/broadcast-hold, and the ADA delivery endpoints never see, destroy or revive a hold delivery.
FastAPI's TestClient on a file SQLite database (real SQL, one session per request as in production).
"""
import asyncio
import shutil
import time
from datetime import datetime, timedelta

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, text
from sqlalchemy.orm import sessionmaker

from tests.fakes import fake_hl  # noqa: F401  (stubs the Hyperliquid SDK, absent from the gate venv)

import follower_endpoints as fe
import follower_models as fm
import order_utils

MASTER_KEY = 'test-master-key-t11'
NOW_MS = 1_790_000_000_000
MTID, MTID_B = 'a' * 32, 'b' * 32


@pytest.fixture(scope='module')
def template(tmp_path_factory):
    """The empty schema, built once: a file copy per test is much faster than create_all."""
    path = tmp_path_factory.mktemp('schema') / 'h.db'
    engine = create_engine('sqlite:///%s' % path)
    fm.Base.metadata.create_all(engine)
    with engine.begin() as c:
        c.execute(text('CREATE UNIQUE INDEX ux_signals_master_trade_id ON signals(master_trade_id) '
                       'WHERE master_trade_id IS NOT NULL'))
        c.execute(text('CREATE TABLE IF NOT EXISTS error_logs '
                       '(api_key TEXT, error_type TEXT, error_message TEXT, context TEXT)'))
    engine.dispose()
    return path


@pytest.fixture
def app(monkeypatch, tmp_path, template):
    shutil.copy(template, tmp_path / 'h.db')
    engine = create_engine('sqlite:///%s' % (tmp_path / 'h.db'), connect_args={'check_same_thread': False})
    Session = sessionmaker(bind=engine)

    def get_db():
        s = Session()
        try:
            yield s
        finally:
            s.close()
    api = FastAPI()
    api.include_router(fe.router)
    api.dependency_overrides[fe.get_db] = get_db
    monkeypatch.setattr(fe, 'MASTER_API_KEY', MASTER_KEY)
    monkeypatch.setattr(fe, '_now_ms', lambda: NOW_MS)
    mails = []

    async def notify(title, details, level='warning'):
        mails.append(title)
    monkeypatch.setattr(order_utils, 'notify_admin', notify)
    monkeypatch.setenv('HOLD_ENABLED', '1')
    monkeypatch.setenv('GUARDIAN_MODE', 'enforce')
    monkeypatch.setenv('HOLD_USER_ALLOWLIST', '*')
    for name in ('HOLD_MAX_RISK_PCT', 'CLOSE_KNOWN_SYMBOLS'):
        monkeypatch.delenv(name, raising=False)
    client = TestClient(api, raise_server_exceptions=False)
    client.api, client.engine, client.Session, client.mails = api, engine, Session, mails
    return client


def users(app, n=4, **kw):
    with app.Session() as s:
        for i in range(1, n + 1):
            values = dict(access_granted=True, agent_active=True, credentials_set=True)
            values.update(kw)
            s.add(fm.User(id=i, api_key='nk_%d' % i, email='u%d@example.com' % i, **values))
        s.commit()


def q(app, sql, **p):
    with app.engine.connect() as c:
        return [tuple(r) for r in c.execute(text(sql), p)]


def run(app, sql, **p):
    with app.engine.begin() as c:
        c.execute(text(sql), p)


def count(app, table):
    return q(app, 'SELECT COUNT(*) FROM %s' % table)[0][0]


def nothing_written(app):
    return [count(app, t) for t in ('signals', 'signal_deliveries', 'hold_offers')] == [0, 0, 0]


def payload(**over):
    d = {'master_trade_id': MTID, 'leader_trade_id': 'L-1', 'action': 'BUY', 'symbol': 'BNB/USDT',
         'ref_entry': '600.0', 'stop_loss': '570.0', 'r_b': '0.02', 'n2': '0.5',
         'leader_entry_ms': NOW_MS - 3_600_000, 'offer_ms': NOW_MS - 1000, 'offer_kind': 'entry', 'protocol': 'hold-1'}
    d.update(over)
    return d


def reoffer(**over):
    return payload(**dict(dict(offer_kind='reoffer', offer_ms=NOW_MS - 500), **over))


def post(app, body, key=MASTER_KEY):
    return app.post('/api/broadcast-hold', json=body, headers={'X-Master-Key': key} if key else {})


def handled(app):
    run(app, 'UPDATE signal_deliveries SET acknowledged = 1')


def add_position(app, uid, signal_id, status, entry='E'):
    with app.Session() as s:
        s.add(fm.OpenPosition(user_id=uid, signal_id=signal_id, entry_order_id=entry, symbol='BNB/USDT',
                              hl_coin='BNB', side='BUY', quantity=1.0, target_tp=None, target_sl=570.0,
                              kind='hold', status=status))
        s.commit()


def delivered(app, offer_ms):
    return [r[0] for r in q(app, 'SELECT user_id FROM signal_deliveries WHERE offer_ms = :o ORDER BY user_id',
                            o=offer_ms)]


# ================================================================ refusals
@pytest.mark.parametrize('key', ['wrong', None])
def test_the_master_key_is_needed(app, key):
    users(app)
    assert post(app, payload(), key=key).status_code == 401
    assert nothing_written(app)


@pytest.mark.parametrize('over', [{'action': 'SELL'}, {'r_b': '0.2'}, {'stop_loss': '601'}, {'symbol': 'ADA/USDT'},
                                  {'protocol': 'hold-2'}, {'offer_ms': 1}, {'master_trade_id': 'x'}])
def test_a_bad_payload_is_422_and_writes_nothing(app, over):
    users(app)
    assert post(app, payload(**over)).status_code == 422
    assert nothing_written(app)


def test_a_body_that_is_not_json_is_422(app):
    r = app.post('/api/broadcast-hold', content=b'{', headers={'X-Master-Key': MASTER_KEY})
    assert r.status_code == 422


@pytest.mark.parametrize('name, value', [('HOLD_ENABLED', None), ('HOLD_ENABLED', '0'), ('GUARDIAN_MODE', 'shadow'),
                                         ('GUARDIAN_MODE', None)])
def test_the_switch_off_is_a_200_noop(app, monkeypatch, name, value):
    users(app)
    monkeypatch.delenv(name) if value is None else monkeypatch.setenv(name, value)
    r = post(app, payload())
    assert r.status_code == 200 and r.json()['skipped'] == 'HOLD_DISABLED' and r.json()['delivered_to'] == 0
    assert nothing_written(app)


# ================================================================ the offer
def test_the_first_offer_writes_a_tp_less_hold_signal_deliveries_and_the_offer_and_is_idempotent(app):
    users(app)
    r = post(app, payload())
    assert r.status_code == 200, r.text
    assert r.json()['delivered_to'] == 4 and r.json()['duplicate'] is False and r.json()['signal_id']
    assert q(app, 'SELECT strategy, take_profit, stop_loss, entry_price, hold_r_b, hold_n2, master_trade_id, action, '
                  'symbol, risk_pct, hold_leader_trade_id, hold_leader_entry_ms FROM signals') == [
        ('hold', None, 570.0, 600.0, 0.02, 0.5, MTID, 'BUY', 'BNB/USDT', 0.02, 'L-1', NOW_MS - 3_600_000)]
    assert delivered(app, NOW_MS - 1000) == [1, 2, 3, 4]
    assert q(app, 'SELECT master_trade_id, offer_ms, offer_kind, delivered FROM hold_offers') == [
        (MTID, NOW_MS - 1000, 'entry', 4)]
    again = post(app, payload())
    assert again.status_code == 200 and again.json()['duplicate'] is True
    assert count(app, 'signal_deliveries') == 4 and count(app, 'signals') == 1
    run(app, "INSERT INTO master_closes (master_trade_id, symbol, side, reason, master_closed_ms) "
             "VALUES (:m, 'BNB/USDT', 'BUY', 'leader_exit', 1)", m=MTID)
    assert post(app, payload()).json()['duplicate'] is True          # a stored offer stays "duplicate"


def test_only_followers_who_can_trade_and_are_on_the_hold_allowlist_get_it(app, monkeypatch):
    users(app, 7)
    run(app, 'UPDATE follower_users SET access_granted = 0 WHERE id = 1')
    run(app, 'UPDATE follower_users SET agent_active = 0 WHERE id = 2')
    run(app, 'UPDATE follower_users SET credentials_set = 0 WHERE id = 3')
    run(app, 'UPDATE follower_users SET hold_enabled = 0 WHERE id = 4')
    run(app, 'UPDATE follower_users SET hold_enabled = NULL WHERE id = 5')
    monkeypatch.setenv('HOLD_USER_ALLOWLIST', '1,2,3,4,5,u6@example.com')
    assert post(app, payload()).status_code == 200
    assert delivered(app, NOW_MS - 1000) == [5, 6]


@pytest.mark.parametrize('raw', [None, '', ' , '])
def test_a_blank_allowlist_is_nobody(app, monkeypatch, raw):
    users(app)
    monkeypatch.delenv('HOLD_USER_ALLOWLIST') if raw is None else monkeypatch.setenv('HOLD_USER_ALLOWLIST', raw)
    r = post(app, payload())
    assert r.status_code == 200 and r.json()['delivered_to'] == 0
    assert count(app, 'signal_deliveries') == 0 and count(app, 'hold_offers') == 1


def test_a_reoffer_reuses_the_signal_and_skips_rows_and_sitouts(app):
    users(app, 7)
    post(app, payload())
    handled(app)
    add_position(app, 1, 1, 'open')
    add_position(app, 2, 1, 'closed')
    add_position(app, 3, 1, 'closed_manual', entry='pending-entry')     # may have traded: blocks
    add_position(app, 4, 1, 'closed_manual', entry='not-entered')       # proven never entered: does not block
    add_position(app, 5, 1, 'needs_review')
    add_position(app, 7, 1, 'open', entry='not-entered')                # not ended: blocks
    run(app, "INSERT INTO hold_sitouts (user_id, master_trade_id, reason) VALUES (6, :m, 'STOPPED_OUT')", m=MTID)
    r = post(app, reoffer())
    assert r.status_code == 200 and r.json()['delivered_to'] == 1
    assert delivered(app, NOW_MS - 500) == [4]
    assert count(app, 'signals') == 1 and count(app, 'hold_offers') == 2


def test_a_row_of_the_same_leader_trade_under_another_id_blocks(app):
    users(app, 2)
    post(app, payload())
    handled(app)
    with app.Session() as s:                      # a twin written before the 409 existed
        s.add(fm.Signal(id=9, signal_id='twin', action='BUY', symbol='BNB/USDT', entry_price=600.0, stop_loss=570.0,
                        take_profit=None, strategy='hold', hold_r_b=0.02, hold_n2=0.5, hold_leader_trade_id='L-1',
                        master_trade_id=MTID_B))
        s.commit()
    add_position(app, 1, 9, 'closed')
    assert post(app, reoffer()).status_code == 200
    assert delivered(app, NOW_MS - 500) == [2]


def test_a_reoffer_cannot_slip_past_the_leader_block_with_another_leader_id(app):
    users(app, 2)
    post(app, payload())
    handled(app)
    with app.Session() as s:
        s.add(fm.Signal(id=9, signal_id='twin', action='BUY', symbol='BNB/USDT', entry_price=600.0, stop_loss=570.0,
                        take_profit=None, strategy='hold', hold_leader_trade_id='L-1', master_trade_id=MTID_B))
        s.commit()
    add_position(app, 1, 9, 'open')
    assert post(app, reoffer(leader_trade_id='L-other')).status_code == 200
    assert delivered(app, NOW_MS - 500) == [2]


def test_a_pending_delivery_is_not_doubled_but_an_expired_failed_or_handled_one_does_not_block(app):
    users(app, 4)
    post(app, payload())
    run(app, 'UPDATE signal_deliveries SET delivered_at = :t WHERE user_id = 2',
        t=datetime.utcnow() - timedelta(minutes=20))
    run(app, 'UPDATE signal_deliveries SET failed = 1 WHERE user_id = 3')
    run(app, 'UPDATE signal_deliveries SET acknowledged = 1 WHERE user_id = 4')
    assert post(app, reoffer()).json()['delivered_to'] == 3
    assert delivered(app, NOW_MS - 500) == [2, 3, 4]


@pytest.mark.parametrize('over', [{'stop_loss': '580.0'}, {'ref_entry': '601.0'}, {'r_b': '0.03'}, {'n2': '0.6'}])
def test_changed_parameters_are_422_and_write_nothing_more(app, over):
    users(app)
    post(app, payload())
    handled(app)
    assert post(app, reoffer(**over)).status_code == 422
    assert count(app, 'signal_deliveries') == 4 and count(app, 'hold_offers') == 1


def test_an_id_of_an_ada_signal_is_422(app):
    users(app)
    for i, strategy in enumerate(("'t1'", 'NULL')):
        mtid = str(i) * 32
        run(app, "INSERT INTO signals (signal_id, action, symbol, entry_price, stop_loss, take_profit, "
                 "master_trade_id, strategy) VALUES (:s, 'BUY', 'BNB/USDT', 600, 570, 700, :m, " + strategy + ")",
            s='ada%d' % i, m=mtid)
        r = post(app, payload(master_trade_id=mtid))
        assert r.status_code == 422 and 'non-hold' in r.json()['detail']
    assert count(app, 'signal_deliveries') == 0 and count(app, 'hold_offers') == 0


def test_a_trade_the_master_closed_is_not_offered(app):
    users(app)
    run(app, "INSERT INTO master_closes (master_trade_id, symbol, side, reason, master_closed_ms) "
             "VALUES (:m, 'BNB/USDT', 'BUY', 'leader_exit', 1)", m=MTID)
    r = post(app, payload())
    assert r.status_code == 200 and r.json()['skipped'] == 'HOLD_ALREADY_CLOSED'
    assert nothing_written(app)


def test_a_new_id_for_a_known_leader_trade_is_409_with_an_alarm(app):
    users(app)
    post(app, payload())
    handled(app)
    r = post(app, payload(master_trade_id=MTID_B))
    assert r.status_code == 409 and 'HOLD_DUPLICATE_LEADER_TRADE' in r.json()['detail']
    assert count(app, 'signals') == 1 and count(app, 'hold_offers') == 1 and count(app, 'signal_deliveries') == 4
    assert q(app, 'SELECT error_type FROM error_logs') == [('HOLD_DUPLICATE_LEADER_TRADE',)]
    assert len(app.mails) == 1
    assert post(app, payload(master_trade_id=MTID_B, leader_trade_id='L-2')).status_code == 200


def test_the_409_does_not_need_the_alarm_to_work(app, monkeypatch):
    users(app)
    post(app, payload())
    run(app, 'DROP TABLE error_logs')

    async def boom(**kw):
        raise RuntimeError('mail down')
    monkeypatch.setattr(order_utils, 'notify_admin', boom)
    assert post(app, payload(master_trade_id=MTID_B)).status_code == 409


# ================================================================ failures
def fail_on(app, needle):
    def die(conn, cursor, statement, parameters, context, executemany):
        if needle in statement:
            raise RuntimeError('database gone')
    event.listen(app.engine, 'before_cursor_execute', die)
    return lambda: event.remove(app.engine, 'before_cursor_execute', die)


@pytest.mark.parametrize('needle', ['FROM hold_offers', 'FROM master_closes', 'FROM signals', 'FROM follower_users',
                                    'FROM open_positions', 'FROM hold_sitouts', 'FROM signal_deliveries',
                                    'INSERT INTO signal_deliveries', 'INSERT INTO hold_offers'])
def test_any_failure_before_the_commit_is_500_leaves_nothing_and_the_same_offer_then_works(app, needle):
    users(app)
    heal = fail_on(app, needle)
    r = post(app, payload())
    heal()
    assert r.status_code == 500
    assert nothing_written(app)
    r = post(app, payload())
    assert r.status_code == 200 and r.json()['delivered_to'] == 4 and r.json()['duplicate'] is False


def test_an_integrity_error_without_a_stored_offer_is_500_not_duplicate(app):
    users(app)
    run(app, "CREATE TRIGGER no_delivery BEFORE INSERT ON signal_deliveries "
             "BEGIN SELECT RAISE(ABORT, 'constraint'); END")
    r = post(app, payload())
    assert r.status_code == 500, r.text
    assert nothing_written(app)


def test_an_offer_another_process_stored_first_is_duplicate(app, monkeypatch):
    users(app)
    post(app, payload())
    handled(app)
    real = fe._hold_eligible_users

    def other_container_wins(db, *a):
        found = real(db, *a)
        run(app, "INSERT INTO hold_offers (master_trade_id, offer_ms, offer_kind) VALUES (:m, :o, 'reoffer')",
            m=MTID, o=NOW_MS - 500)
        return found
    monkeypatch.setattr(fe, '_hold_eligible_users', other_container_wins)
    r = post(app, reoffer())
    assert r.status_code == 200 and r.json()['duplicate'] is True, r.text
    assert count(app, 'signal_deliveries') == 4


def together(app, *bodies):
    async def go():
        transport = httpx.ASGITransport(app=app.api, raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url='http://t') as c:
            return await asyncio.gather(*(c.post('/api/broadcast-hold', json=b,
                                                 headers={'X-Master-Key': MASTER_KEY}) for b in bodies))
    return asyncio.run(go())


@pytest.fixture
def slow_record(monkeypatch):
    """Widen the gap between the checks and the commit: a second request must still not get in between."""
    real = fe._hold_eligible_users

    def slow(*a):
        found = real(*a)
        time.sleep(0.3)
        return found
    monkeypatch.setattr(fe, '_hold_eligible_users', slow)


def test_two_identical_posts_at_once_give_one_offer(app, slow_record):
    users(app)
    a, b = together(app, payload(), payload())
    assert (a.status_code, b.status_code) == (200, 200), (a.text, b.text)
    assert sorted([a.json()['duplicate'], b.json()['duplicate']]) == [False, True]
    assert count(app, 'signals') == 1 and count(app, 'signal_deliveries') == 4 and count(app, 'hold_offers') == 1


def test_two_ids_for_one_leader_trade_at_once_give_one_signal(app, slow_record):
    users(app)
    a, b = together(app, payload(), payload(master_trade_id=MTID_B))
    assert sorted([a.status_code, b.status_code]) == [200, 409], (a.text, b.text)
    assert count(app, 'signals') == 1 and count(app, 'signal_deliveries') == 4


# ================================================================ the customer's delivery endpoints
def get(app, path, uid=1):
    return app.get(path, headers={'X-API-Key': 'nk_%d' % uid})


def old_hold(app):
    users(app, 1)
    assert post(app, payload()).status_code == 200
    run(app, 'UPDATE signals SET created_at = :t', t=datetime.utcnow() - timedelta(days=5))
    return q(app, 'SELECT id FROM signal_deliveries')[0][0]


def ada(app, delivery_id, strategy, age=timedelta(), failed=False):
    with app.Session() as s:
        s.add(fm.Signal(id=delivery_id, signal_id='ada%d' % delivery_id, action='BUY', symbol='ADA/USDT',
                        entry_price=0.5, stop_loss=0.45, take_profit=0.55, leverage=2, risk_pct=0.01,
                        created_at=datetime.utcnow() - age))
        s.add(fm.SignalDelivery(id=delivery_id, signal_id=delivery_id, user_id=1, failed=failed))
        s.commit()
    if strategy is None:
        run(app, 'UPDATE signals SET strategy = NULL WHERE id = :i', i=delivery_id)


def test_polling_never_returns_or_acknowledges_a_hold(app):
    old_hold(app)
    r = get(app, '/api/latest-signal')
    assert r.status_code == 200 and r.json()['signal'] is None and r.json()['message'] == 'No new signals'
    assert q(app, 'SELECT acknowledged FROM signal_deliveries') == [(0,)]


@pytest.mark.parametrize('strategy', ['t1', None])
def test_polling_still_returns_and_expires_ada_beside_a_hold(app, strategy):
    hold_id = old_hold(app)
    run(app, 'UPDATE signals SET created_at = :t', t=datetime.utcnow() + timedelta(minutes=1))  # the hold is newest
    ada(app, 50, strategy)
    assert get(app, '/api/latest-signal').json()['signal']['signal_id'] == 'ada50'
    run(app, 'UPDATE signals SET created_at = :t WHERE id = 50', t=datetime.utcnow() - timedelta(hours=1))
    assert 'expired' in get(app, '/api/latest-signal').json()['message']
    assert q(app, 'SELECT id, acknowledged FROM signal_deliveries ORDER BY id') == [(hold_id, 0), (50, 1)]


@pytest.mark.parametrize('strategy', ['t1', None])
def test_failed_signals_lists_ada_only(app, strategy):
    old_hold(app)
    run(app, 'UPDATE signal_deliveries SET failed = 1')
    ada(app, 50, strategy, failed=True)
    r = get(app, '/api/failed-signals')
    assert r.status_code == 200 and [s['delivery_id'] for s in r.json()['failed_signals']] == [50]


def retry(app, delivery_id):
    return app.post('/api/retry-failed-signal', json={'failed_signal_id': delivery_id}, headers={'X-API-Key': 'nk_1'})


def test_retry_cannot_revive_a_hold(app):
    hold_id = old_hold(app)
    run(app, "UPDATE signal_deliveries SET failed = 1, acknowledged = 1, executed = 1, failure_reason = 'x'")
    before = q(app, 'SELECT * FROM signal_deliveries')
    assert retry(app, hold_id).status_code == 404
    assert q(app, 'SELECT * FROM signal_deliveries') == before


@pytest.mark.parametrize('strategy', ['t1', None])
def test_retry_still_revives_ada(app, strategy):
    users(app, 1)
    ada(app, 50, strategy, failed=True)
    assert retry(app, 50).status_code == 200
    assert q(app, 'SELECT failed, acknowledged FROM signal_deliveries') == [(0, 0)]


def test_acknowledging_again_does_not_move_the_first_stamp(app):
    """The monitor falls back to this stamp for the start of the trade: a customer must not be able to move it."""
    users(app, 1)
    ada(app, 50, 't1')
    first = '2026-12-01 00:00:00.000000'
    run(app, 'UPDATE signal_deliveries SET acknowledged = 1, acknowledged_at = :t', t=first)
    r = app.post('/api/acknowledge-signal', headers={'X-API-Key': 'nk_1'}, json={'delivery_id': 50})
    assert r.status_code == 200
    assert q(app, 'SELECT acknowledged_at FROM signal_deliveries') == [(first,)]


# ================================================================ a customer cannot date their own acknowledgment
def confirm(app, delivery_id, executed_at):
    return app.post('/api/confirm-execution', json={'delivery_id': delivery_id, 'executed_at': executed_at},
                    headers={'X-API-Key': 'nk_1'})


def a_delivery(app, **kw):
    with app.Session() as s:
        d = fm.SignalDelivery(user_id=1, signal_id=1, acknowledged=False, **kw)
        s.add(d)
        s.commit()
        return d.id


def stamps(app, delivery_id):
    with app.Session() as s:
        d = s.get(fm.SignalDelivery, delivery_id)
        return d.acknowledged_at, d.executed_at


def test_confirm_execution_stamps_server_time_not_the_customers(app):
    """acknowledged_at far in the future would keep the guardian 'busy', so off, for that account for years."""
    users(app, 1)
    did = a_delivery(app)
    before = datetime.utcnow()
    assert confirm(app, did, '2099-01-01T00:00:00').status_code == 200
    acknowledged_at, executed_at = stamps(app, did)
    assert before <= acknowledged_at <= datetime.utcnow() and executed_at.year == 2099


def test_confirm_execution_leaves_an_existing_acknowledgment_stamp(app):
    users(app, 1)
    first = datetime(2026, 1, 2, 3, 4, 5)
    did = a_delivery(app, acknowledged_at=first)
    assert confirm(app, did, '2099-01-01T00:00:00').status_code == 200
    assert stamps(app, did)[0] == first
