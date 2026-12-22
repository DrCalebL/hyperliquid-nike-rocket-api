"""
HL wave 4 build plan task 4.4b: what the real sender posts is accepted by the real follower endpoints and lands in the
state the trading loop reads. tests/fixtures/hl_sender_wire.json is a byte copy of the master repo's file, caught at
requests.post from the real sender (path, body, now_ms, header names). Never adapt a payload here: a refusal is a finding.

The trading loop's own SQL text is run, unmodified, by the real HostedTradingLoop on the same SQLite file; only the
Postgres time expressions are translated (the hold's offer window is judged at the fixture's now_ms).
"""
import asyncio
import hashlib
import json
import os
import re
import shutil
from contextlib import asynccontextmanager
from datetime import datetime, timedelta

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from tests.fakes.fake_hl import venue  # noqa: F401  (pytest fixture; fake_hl also stubs the absent SDK)

import close_guard
import follower_endpoints as fe
import follower_models as fm
import hosted_trading_loop as htl
import order_utils

FIXTURE = os.path.join(os.path.dirname(__file__), 'fixtures', 'hl_sender_wire.json')
FIXTURE_SHA256 = '6fe4999ad785bccfc48586277a78b4dde4fac77e4c80e4236427c91c4b3b5e4b'          # of the file with LF line ends; the sender's test pins the same
with open(FIXTURE, encoding='utf-8') as _f:
    WIRE = json.load(_f)
MASTER_KEY = 'test-master-key-w4'
ENTRIES = ('ada_entry_buy', 'ada_entry_sell')
CLOSES = ('ada_close_time_exit', 'ada_close_leader_exit', 'bnb_close_leader_exit')
TABLES = ('signals', 'signal_deliveries', 'hold_offers', 'master_closes', 'close_jobs')


@pytest.fixture(scope='module')
def template(tmp_path_factory):
    path = tmp_path_factory.mktemp('wire') / 'schema.db'
    engine = create_engine('sqlite:///%s' % path)
    fm.Base.metadata.create_all(engine)
    with engine.begin() as c:
        c.execute(text('CREATE UNIQUE INDEX ux_signals_master_trade_id ON signals(master_trade_id) '
                       'WHERE master_trade_id IS NOT NULL'))
    engine.dispose()
    return path


# ---------------------------------------------------------------- the trading loop's reads on the same database
def sqlite_sql(sql, now_ms):
    sql = sql.replace('EXTRACT(EPOCH FROM (NOW() - cj.created_at))',
                      "((julianday('now') - julianday(cj.created_at)) * 86400)")
    sql = sql.replace('EXTRACT(EPOCH FROM NOW()) * 1000', str(now_ms))
    sql = re.sub(r"NOW\(\) - INTERVAL '(\d+) (minutes|hours)'", r"datetime('now', '-\1 \2')", sql)
    assert 'NOW()' not in sql and 'INTERVAL' not in sql and 'EXTRACT' not in sql, sql
    return re.sub(r'\$(\d+)', r':p\1', sql)


class LoopPool:
    """asyncpg's fetch, for the loop's read statements, on the endpoints' SQLite file."""

    def __init__(self, engine):
        self.engine, self.now_ms = engine, 0

    @asynccontextmanager
    async def acquire(self):
        yield self

    async def fetch(self, sql, *args):
        with self.engine.connect() as c:
            params = {'p%d' % i: a for i, a in enumerate(args, 1)}
            return [dict(r) for r in c.execute(text(sqlite_sql(sql, self.now_ms)), params).mappings()]


@pytest.fixture
def app(monkeypatch, tmp_path, template, venue):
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
    monkeypatch.setattr(htl, '_CLOSE_LOG', close_guard.CloseEventLog(
        str(tmp_path / 'close.jsonl'), venue='hyperliquid', service='t', config=htl.close_flags(), host='h',
        code_sha='s', free_bytes_fn=lambda d: 10 ** 12))

    async def notify(title, details, level='warning'):
        pass
    monkeypatch.setattr(order_utils, 'notify_admin', notify)
    for name, value in (('HOLD_ENABLED', '1'), ('GUARDIAN_MODE', 'enforce'), ('HOLD_USER_ALLOWLIST', '*'),
                        ('ENTRY_USER_ALLOWLIST', '*')):
        monkeypatch.setenv(name, value)
    for name in ('HOLD_MAX_RISK_PCT', 'CLOSE_KNOWN_SYMBOLS'):
        monkeypatch.delenv(name, raising=False)
    client = TestClient(api, raise_server_exceptions=False)
    client.engine, client.Session, client.mp = engine, Session, monkeypatch
    client.pool = LoopPool(engine)
    client.loop = htl.HostedTradingLoop(client.pool)
    with Session() as s:
        for i in (1, 2, 3):
            s.add(fm.User(id=i, api_key='nk_%d' % i, email='u%d@example.com' % i, access_granted=True,
                          agent_active=True, credentials_set=True, hl_private_key_encrypted='enc',
                          hl_wallet_address='0x%040x' % i))
        s.commit()
    return client


def q(app, sql, **p):
    with app.engine.connect() as c:
        return [tuple(r) for r in c.execute(text(sql), p)]


def run(app, sql, **p):
    with app.engine.begin() as c:
        c.execute(text(sql), p)


def written(app):
    return {t: q(app, 'SELECT COUNT(*) FROM %s' % t)[0][0] for t in TABLES}


NOTHING = dict.fromkeys(TABLES, 0)


def send(app, case, key=MASTER_KEY, body=None, now_ms=None):
    """POST the fixture case as the sender does: its path, its body, its header names, its clock."""
    row = WIRE[case]
    now = row['now_ms'] if now_ms is None else now_ms
    app.mp.setattr(fe, '_now_ms', lambda: now)
    app.pool.now_ms = now
    values = {'Content-Type': 'application/json', 'X-Master-Key': key}
    headers = {h: values[h] for h in row['headers'] if values[h] is not None}
    return app.post(row['path'], content=json.dumps(row['body'] if body is None else body), headers=headers)


def ok(response):
    assert response.status_code == 200, (response.status_code, response.text)
    return response.json()


def test_the_fixture_is_the_senders_file():
    with open(FIXTURE, 'rb') as f:
        assert hashlib.sha256(f.read().replace(b'\r\n', b'\n')).hexdigest() == FIXTURE_SHA256
    assert sorted(WIRE) == sorted(ENTRIES + CLOSES + ('hold_entry', 'hold_reoffer'))


# ---------------------------------------------------------------- ADA entry
@pytest.mark.parametrize('case', ENTRIES)
def test_an_ada_entry_is_picked_up_by_the_poll_with_the_senders_numbers(app, case):
    body = WIRE[case]['body']
    out = ok(send(app, case))
    assert out['delivered_to'] == 3 and not out.get('duplicate')

    pending = asyncio.run(app.loop.get_pending_signals_batched())
    assert sorted(p['user_id'] for p in pending) == [1, 2, 3]
    for item in pending:
        user, signal = app.loop._user_and_signal(item)
        assert signal['signal_id'] == out['signal_id'] and signal['strategy'] == 't1'
        assert {k: signal[k] for k in ('action', 'symbol', 'entry_price', 'stop_loss', 'take_profit', 'leverage',
                                       'risk_pct')} == {k: body[k] for k in (
                                           'action', 'symbol', 'entry_price', 'stop_loss', 'take_profit', 'leverage',
                                           'risk_pct')}
        assert app.loop._entry_refusal(user, signal, htl.T1_PLAN) is None
    assert q(app, 'SELECT master_trade_id FROM signals WHERE signal_id = :s', s=out['signal_id']) == [
        (body['master_trade_id'],)]

    again = ok(send(app, case))
    assert again['duplicate'] is True and again['signal_id'] == out['signal_id'] and again['delivered_to'] == 0
    assert written(app) == dict(NOTHING, signals=1, signal_deliveries=3)


# ---------------------------------------------------------------- BNB hold
def hold_pending(app):
    return sorted(asyncio.run(app.loop._read_pending_holds()), key=lambda p: p['user_id'])


def check_hold_pending(app, case):
    body = WIRE[case]['body']
    pending = hold_pending(app)
    assert [p['user_id'] for p in pending] == [1, 2, 3]
    for item in pending:
        user, signal = app.loop._user_and_signal(item)
        assert (signal['strategy'], signal['action'], signal['symbol'], signal['master_trade_id']) == (
            'hold', 'BUY', 'BNB/USDT', body['master_trade_id'])
        assert (signal['entry_price'], signal['stop_loss'], signal['take_profit']) == (
            float(body['ref_entry']), float(body['stop_loss']), None)
        assert (signal['hold_r_b'], signal['hold_n2'], signal['risk_pct'], signal['offer_ms']) == (
            float(body['r_b']), float(body['n2']), float(body['r_b']), body['offer_ms'])
        assert app.loop._entry_refusal(user, signal, htl.HOLD_PLAN) is None
    assert asyncio.run(app.loop.get_pending_signals_batched()) == []          # never on the ADA path
    return pending


def test_the_hold_offer_and_its_re_offer_meet_the_hold_poll(app):
    out = ok(send(app, 'hold_entry'))
    assert out['delivered_to'] == 3 and out['duplicate'] is False
    first = check_hold_pending(app, 'hold_entry')
    app.pool.now_ms += 16 * 60_000                                            # the window is really judged
    assert hold_pending(app) == []
    assert ok(send(app, 'hold_entry'))['duplicate'] is True

    # the next day: the first delivery is long out of its 15 minutes
    run(app, 'UPDATE signal_deliveries SET delivered_at = :t', t=datetime.utcnow() - timedelta(hours=21))
    out2 = ok(send(app, 'hold_reoffer'))
    assert out2['delivered_to'] == 3 and out2['signal_id'] == out['signal_id']
    second = check_hold_pending(app, 'hold_reoffer')
    assert {p['delivery_id'] for p in first}.isdisjoint(p['delivery_id'] for p in second)
    assert ok(send(app, 'hold_reoffer'))['duplicate'] is True
    assert written(app) == dict(NOTHING, signals=1, signal_deliveries=6, hold_offers=2)


def test_a_second_id_for_the_same_binance_hold_is_409(app):
    ok(send(app, 'hold_entry'))
    before = written(app)
    r = send(app, 'hold_entry', body=dict(WIRE['hold_entry']['body'], master_trade_id='f' * 32))
    assert r.status_code == 409, r.text
    assert written(app) == before


def test_with_the_hold_off_the_offer_is_a_200_noop(app):
    app.mp.setenv('HOLD_ENABLED', '0')
    for case in ('hold_entry', 'hold_reoffer'):
        assert ok(send(app, case))['skipped'] == 'HOLD_DISABLED'
    assert written(app) == NOTHING


# ---------------------------------------------------------------- CLOSE
def add_signal(app, mtid, symbol, side):
    with app.Session() as s:
        sig = fm.Signal(signal_id='seed-%s' % mtid, action=side, symbol=symbol, entry_price=1.0, stop_loss=0.9,
                        take_profit=1.2, master_trade_id=mtid)
        s.add(sig)
        s.commit()
        return sig.id


def add_row(app, uid, signal_id, symbol, side, status='open', kind='t1'):
    with app.Session() as s:
        row = fm.OpenPosition(user_id=uid, signal_id=signal_id, entry_order_id='E%d' % uid, symbol=symbol,
                              hl_coin=symbol.split('/')[0], side=side, quantity=1.0, target_tp=None, target_sl=0.9,
                              status=status, kind=kind)
        s.add(row)
        s.commit()
        return row.id


@pytest.mark.parametrize('case, opened_by', [('ada_close_time_exit', 'ada_entry_buy'),
                                             ('ada_close_leader_exit', None),
                                             ('bnb_close_leader_exit', 'hold_entry')])
def test_a_close_makes_a_job_for_its_own_trade_only(app, case, opened_by):
    body = WIRE[case]['body']
    mtid, symbol, side = body['master_trade_id'], body['symbol'], body['side']
    kind = 'hold' if symbol.startswith('BNB') else 't1'
    if opened_by:                              # the sender's own entry, under the same id as its close
        assert WIRE[opened_by]['body']['master_trade_id'] == mtid
        ok(send(app, opened_by))
        [(signal_id,)] = q(app, 'SELECT id FROM signals WHERE master_trade_id = :m', m=mtid)
    else:                                      # the fixture has no entry for this id
        signal_id = add_signal(app, mtid, symbol, side)
    mine = add_row(app, 1, signal_id, symbol, side, kind=kind)
    add_row(app, 2, add_signal(app, 'e' * 32, symbol, side), symbol, side, kind=kind)        # another trade
    add_row(app, 3, add_signal(app, None, symbol, side), symbol, side, kind=kind)            # no master id
    add_row(app, 3, signal_id, symbol, side, status='closed', kind=kind)                     # already ended

    assert ok(send(app, case)) == {'accepted': True, 'duplicate': False, 'followers_matched': 1}
    jobs = asyncio.run(app.pool.fetch(htl.SQL_CLOSE_JOBS))
    assert [(j['position_id'], j['user_id'], j['master_trade_id'], j['job_status'], j['payload_symbol'],
             j['payload_side'], j['payload_reason']) for j in jobs] == [
        (mine, 1, mtid, 'pending', symbol, side, body['reason'])]
    [row] = asyncio.run(app.pool.fetch(htl.SQL_CLOSE_ROW, mine))
    assert (row['symbol'], row['side'], row['kind']) == (symbol, side, kind)
    assert asyncio.run(app.pool.fetch(htl.SQL_MASTER_CLOSED, signal_id)) == [{'master_trade_id': mtid}]

    assert ok(send(app, case)) == {'accepted': True, 'duplicate': True, 'followers_matched': 1}
    assert written(app)['close_jobs'] == 1 and written(app)['master_closes'] == 1


@pytest.mark.parametrize('case', CLOSES)
def test_a_close_older_than_48_hours_is_422(app, case):
    r = send(app, case, now_ms=WIRE[case]['now_ms'] + 49 * 3_600_000)
    assert r.status_code == 422, r.text
    assert written(app) == NOTHING


# ---------------------------------------------------------------- the key
@pytest.mark.parametrize('case', sorted(WIRE))
def test_every_route_needs_the_master_key(app, case):
    for key in ('wrong', None):
        assert send(app, case, key=key).status_code == 401
    app.mp.setattr(fe, 'MASTER_API_KEY', None)
    assert send(app, case).status_code == 503
    assert written(app) == NOTHING


def test_an_empty_close_tells_a_right_key_from_a_wrong_one(app):
    """What the deploy tool's wire_check relies on."""
    case = 'ada_close_time_exit'
    assert send(app, case, body={}).status_code == 422
    assert send(app, case, body={}, key='wrong').status_code == 401
    assert written(app) == NOTHING
