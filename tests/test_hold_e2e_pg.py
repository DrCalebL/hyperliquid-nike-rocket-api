"""
The BNB hold end to end on a real Postgres 17: the old table shapes migrated (twice), the real endpoints through
SQLAlchemy, and the real loop, guardian and monitor on asyncpg. Scenarios 1-3 of tests/test_hold_e2e.py.
OUTSIDE the gate list; run once before a push:

    TEST_DATABASE_URL=postgresql://... pytest tests/test_hold_e2e_pg.py      # asyncpg 0.29.0, psycopg2-binary

Use a THROWAWAY database, never production. Each test works in its own schema and drops it afterwards.
"""
import asyncio
import os
import time
import uuid

import pytest
from cryptography.fernet import Fernet
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import DateTime, create_engine
from sqlalchemy.orm import sessionmaker

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_hold import add_bnb, fire_stop

import follower_endpoints as fe
import follower_guard
import follower_models as fm
import hl_rate
import hold_migrations as hm
import hosted_trading_loop as htl
import order_utils
import position_guardian as pg
import position_monitor as pm

URL = os.getenv('TEST_DATABASE_URL')
pytestmark = pytest.mark.skipif(not URL, reason='TEST_DATABASE_URL not set')

MASTER_KEY = 'test-master-key-t13-pg'
MTID, MTID2 = 'a' * 32, 'c' * 32
WALLET = '0x%040x' % 7
# the tables as they were before this wave
OLD_SHAPE = (
    'DROP TABLE hold_offers', 'DROP TABLE hold_sitouts',
    'ALTER TABLE signals DROP COLUMN strategy, DROP COLUMN hold_r_b, DROP COLUMN hold_n2, '
    'DROP COLUMN hold_leader_trade_id, DROP COLUMN hold_leader_entry_ms, ALTER COLUMN take_profit SET NOT NULL',
    'ALTER TABLE signal_deliveries DROP COLUMN offer_ms',
    'ALTER TABLE open_positions DROP COLUMN kind, DROP COLUMN close_job_fill_qty, ALTER COLUMN target_tp SET NOT NULL',
    'ALTER TABLE follower_users DROP COLUMN hold_enabled',
)


async def cycle(loop):
    """One poll cycle, finished: also the hold leg when it runs as its own retained task (`_hold_task`)."""
    await loop.poll_and_execute()
    task = getattr(loop, '_hold_task', None)
    if task is not None and not task.done():
        await task


# Built by the master relay's own payload builder (massive-rocket-algos kraken_hold_relay.py, _hold_payload, at
# f58741f1) from Decimal leader fields; captured here because the gate never imports the other repository. The tests
# change only the ids, the times and (where a scenario says so) the kind.
RELAY_OFFER = {
    'master_trade_id': 'a' * 32, 'leader_trade_id': '1234567890123', 'action': 'BUY', 'symbol': 'BNB/USDT',
    'ref_entry': '600.0', 'stop_loss': '540.0', 'r_b': '0.02', 'n2': '1.0',
    'leader_entry_ms': 1790000000000, 'offer_ms': 1790000060000, 'offer_kind': 'entry', 'protocol': 'hold-1'}


class World:
    def __init__(self, pool, client, venue):
        self.pool, self.client, self.venue, self.skew = pool, client, venue, 0.0
        self.loop = htl.HostedTradingLoop(pool)
        self.guardian = pg.HLPositionGuardian(pool)
        self.monitor = pm.PositionMonitor(pool)
        self.guardian._clock = self.monitor._clock = self.mono

        async def sleep(seconds):
            self.skew += seconds
            await asyncio.sleep(0)
        self.guardian._sleep = sleep

    def mono(self):
        return time.monotonic() + self.skew

    def sync(self):
        with hl_rate._lock:
            hl_rate._events.clear()
        self.venue.now_ms = int(time.time() * 1000)

    async def q(self, sql, *args):
        async with self.pool.acquire() as conn:
            return [dict(r) for r in await conn.fetch(sql, *args)]

    async def advance(self, seconds):
        """Everything stored moves into the past: database, fills and orders, in-process clocks."""
        async with self.pool.acquire() as conn:
            for table in fm.Base.metadata.sorted_tables:
                if not await conn.fetchval('SELECT to_regclass($1) IS NOT NULL', table.name):
                    continue
                cols = [c.name for c in table.columns if isinstance(c.type, DateTime)]
                if cols:
                    await conn.execute('UPDATE %s SET %s' % (table.name, ', '.join(
                        '%s = %s - make_interval(secs => %d)' % (c, c, int(seconds)) for c in cols)))
            await conn.execute('UPDATE signal_deliveries SET offer_ms = offer_ms - %d' % int(seconds * 1000))
        ms = int(seconds * 1000)
        for a in self.venue.accounts.values():
            for f in a['fills']:
                f['time'] -= ms
            for o in a['orders']:
                o['timestamp'] -= ms
        for o in self.venue.oid_orders.values():
            o['timestamp'] -= ms
        for flat in self.guardian._flat.flat.values():
            flat['first_ts'] -= seconds
        self.skew += seconds

    async def poll(self):
        self.sync()
        await cycle(self.loop)

    async def watch(self):
        self.sync()
        await self.monitor.check_all_positions()

    async def round(self):
        await self.advance(200)
        await self.poll()
        self.sync()
        await self.guardian._lane_tick('enforce')
        self.sync()
        await self.guardian._pass(False, 0, self.guardian._clock() + 240.0)
        await self.watch()
        bad = await self.q("SELECT error_type, error_message FROM error_logs WHERE error_type IN "
                           "('GUARDIAN_EXCEPTION', 'HOLD_POLL_ERROR', 'TRADE_CLOSE_RECORD_ERROR', "
                           "'CLOSE_JOBS_ERROR')")
        assert bad == []

    def post(self, path, body):
        r = self.client.post(path, json=body, headers={'X-Master-Key': MASTER_KEY})
        assert r.status_code == 200, (path, r.status_code, r.text)
        return r.json()

    def offer(self, mtid=MTID, kind='entry'):
        self.sync()
        now = self.venue.now_ms
        return self.post('/api/broadcast-hold', dict(
            RELAY_OFFER, master_trade_id=mtid, leader_trade_id='L-' + mtid[:4], leader_entry_ms=now - 60_000,
            offer_ms=now, offer_kind=kind))

    def orders(self, coin, kind='Stop'):
        return [o for o in self.venue.orders(WALLET, coin) if o['orderType'].startswith(kind)]

    def fire(self, coin, px, kind='Stop'):
        self.sync()
        [order] = self.orders(coin, kind)
        fire_stop(self.venue, WALLET, order['oid'], px)

    async def rows(self, coin):
        return await self.q('SELECT * FROM open_positions WHERE hl_coin = $1 ORDER BY id', coin)

    async def trades(self):
        return [r['exit_type'] for r in await self.q('SELECT exit_type FROM trades ORDER BY id')]

    async def assert_hold_open(self, qty=3.333):
        [row] = [r for r in await self.rows('BNB') if r['status'] == 'open']
        assert row['kind'] == 'hold' and row['target_tp'] is None and row['tp_order_id'] is None
        [sl] = self.orders('BNB')
        assert str(sl['oid']) == row['sl_order_id'] and float(sl['triggerPx']) == 540.0 and sl['reduceOnly']
        assert self.venue.szi(WALLET, 'BNB') == pytest.approx(qty)
        return row


@pytest.fixture
async def w(venue, creds, notes, fast_sleep, monkeypatch):
    import asyncpg
    import psycopg2
    schema = 'hle2e_test_' + uuid.uuid4().hex[:12]
    options = '-c search_path=%s -c timezone=UTC' % schema
    admin = await asyncpg.connect(URL)
    await admin.execute('CREATE SCHEMA %s' % schema)
    engine = create_engine(URL.replace('postgresql://', 'postgresql+psycopg2://', 1),
                           connect_args={'options': options})
    pool = world = None
    try:
        fm.Base.metadata.create_all(engine)
        with engine.begin() as c:
            for ddl in OLD_SHAPE:
                c.exec_driver_sql(ddl)
        alerts = []

        def connect():
            return psycopg2.connect(URL, options=options)
        for _ in range(2):
            hm.apply(connect, lambda code, failed: alerts.append(failed), sleep=lambda s: None)
        assert alerts == []
        pool = await asyncpg.create_pool(URL, min_size=2, max_size=8,
                                         server_settings={'search_path': schema, 'timezone': 'UTC'})
        async with pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO follower_users (id, api_key, email, hl_private_key_encrypted, hl_wallet_address, "
                "credentials_set, agent_active, access_granted) VALUES (7, 'nk_test_user_0007_abcdefgh', "
                "'u7@example.com', $1, $2, true, true, true)", creds('0x%064x' % 7), WALLET)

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
        monkeypatch.setattr(pm, 'cipher', Fernet(os.environ['CREDENTIALS_ENCRYPTION_KEY'].encode()))
        monkeypatch.setenv('HOLD_ENABLED', '1')
        monkeypatch.setenv('GUARDIAN_MODE', 'enforce')
        monkeypatch.setenv('HOLD_USER_ALLOWLIST', '*')

        async def notify(title, details, level='warning'):
            return True
        for mod in (pm, order_utils):
            monkeypatch.setattr(mod, 'notify_admin', notify)
        follower_guard._inflight.clear()
        add_bnb(venue, 600.0)
        world = World(pool, TestClient(api, raise_server_exceptions=False), venue)
        yield world
    finally:
        if world is not None:
            world.guardian._pool.shutdown(wait=False)
        if pool is not None:
            await pool.close()
        engine.dispose()
        await admin.execute('DROP SCHEMA %s CASCADE' % schema)
        await admin.close()


async def enter_hold(w, mtid=MTID):
    assert w.offer(mtid)['delivered_to'] == 1
    await w.poll()
    return await w.assert_hold_open()


async def test_s1_offer_entry_ada_beside_it_ada_tp_then_leader_exit(w):
    row = await enter_hold(w)
    await w.round()
    async with w.pool.acquire() as conn:
        sig = await conn.fetchval(
            "INSERT INTO signals (signal_id, action, symbol, entry_price, stop_loss, take_profit, leverage, risk_pct, "
            "created_at) VALUES ('ada-1', 'BUY', 'ADA/USDT', 0.5, 0.45, 0.55, 5, 0.02, NOW()) RETURNING id")
        await conn.execute("INSERT INTO signal_deliveries (signal_id, user_id, acknowledged, failed, delivered_at) "
                           "VALUES ($1, 7, false, false, NOW())", sig)
    await w.poll()
    assert w.venue.szi(WALLET, 'ADA') > 0 and w.orders('ADA') and w.orders('ADA', 'Take')
    await w.round()
    w.fire('ADA', 0.55, 'Take')
    await w.round()
    assert await w.trades() == ['TP'] and w.venue.orders(WALLET, 'ADA') == []
    await w.assert_hold_open()
    w.sync()
    assert w.post('/api/broadcast-close', {
        'protocol': 2, 'action': 'CLOSE', 'master_trade_id': MTID, 'symbol': 'BNB/USDT', 'side': 'BUY',
        'reason': 'leader_exit', 'master_closed_ms': w.venue.now_ms})['followers_matched'] == 1
    await w.poll()
    await w.round()
    assert await w.trades() == ['TP', 'LEADER'] and w.venue.orders(WALLET) == []
    assert w.venue.szi(WALLET, 'BNB') == 0
    assert [r['status'] for r in await w.rows('BNB')] == ['closed']
    [job] = await w.q('SELECT status FROM close_jobs WHERE position_id = $1', row['id'])
    assert job['status'] == 'done'


async def test_s2_a_missed_offer_is_made_again_on_a_five_day_old_signal(w):
    w.offer()
    await w.advance(20 * 60)
    await w.poll()
    assert w.venue.order_calls() == []
    await w.advance(5 * 86400)
    assert w.offer(kind='reoffer')['delivered_to'] == 1
    assert len(await w.q('SELECT id FROM signals')) == 1
    await w.poll()
    await w.assert_hold_open()
    await w.round()
    assert len([r for r in await w.rows('BNB')]) == 1


async def test_s3_a_stopped_hold_is_not_re_entered_but_a_new_leader_trade_is(w):
    await enter_hold(w)
    await w.round()
    w.fire('BNB', 540.0)
    await w.round()
    assert await w.trades() == ['SL']
    assert await w.q('SELECT user_id, master_trade_id, reason FROM hold_sitouts') == [
        {'user_id': 7, 'master_trade_id': MTID, 'reason': 'STOPPED_OUT'}]
    await w.advance(20 * 60)
    assert w.offer(kind='reoffer')['delivered_to'] == 0
    await w.round()
    assert len(await w.rows('BNB')) == 1 and w.venue.orders(WALLET, 'BNB') == []
    await enter_hold(w, MTID2)
    assert await w.trades() == ['SL']
