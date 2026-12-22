"""
The guardian's parity wave 2 statements against a real Postgres. OUTSIDE the gate list; run once before a push:

    TEST_DATABASE_URL=postgresql://... pytest tests/test_guardian_sql_pg.py      # asyncpg 0.29.0

Use a THROWAWAY database, never production. Each test works in its own schema and drops it afterwards.
"""
import json
import os
import uuid
from decimal import Decimal

import pytest
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from tests.fakes import fake_hl  # noqa: F401  (installs the SDK stubs before hosted_trading_loop is imported)

import follower_models as fm
import position_guardian as pg

URL = os.getenv('TEST_DATABASE_URL')
pytestmark = pytest.mark.skipif(not URL, reason='TEST_DATABASE_URL not set')


@pytest.fixture
async def conn():
    import asyncpg
    schema = 'hlg_test_' + uuid.uuid4().hex[:12]
    admin = await asyncpg.connect(URL)
    await admin.execute('CREATE SCHEMA %s' % schema)
    conn = await asyncpg.connect(URL, server_settings={'search_path': schema, 'timezone': 'UTC'})
    try:
        for model in (fm.User, fm.Signal, fm.OpenPosition, fm.MasterClose):
            await conn.execute(str(CreateTable(model.__table__).compile(dialect=postgresql.dialect())))
        yield conn
    finally:
        await conn.close()
        await admin.execute('DROP SCHEMA %s CASCADE' % schema)
        await admin.close()


async def signal(conn, sid, age_s, mid=None):
    return await conn.fetchval(
        "INSERT INTO signals (signal_id, action, symbol, entry_price, stop_loss, take_profit, leverage, "
        "master_trade_id, created_at) VALUES ($1, 'BUY', 'ADA/USDT', 0.5, 0.45, 0.55, 5, $2, "
        "NOW() - make_interval(secs => $3)) RETURNING id", sid, mid, float(age_s))


async def test_seconds_left_in_the_signal_window(conn):
    assert await conn.fetchval(pg.SQL_SIGNAL_LEFT) is None
    await signal(conn, 'old', 600)
    assert await conn.fetchval(pg.SQL_SIGNAL_LEFT) is None
    await signal(conn, 'a', 100)
    await signal(conn, 'b', 30)
    assert 145 < float(await conn.fetchval(pg.SQL_SIGNAL_LEFT)) <= 150


@pytest.mark.parametrize('context_type', ['TEXT', 'JSONB'])      # main.py and admin_dashboard.py differ
async def test_rows_past_the_max_hold(context_type, conn):
    await conn.execute("CREATE TABLE error_logs (id SERIAL PRIMARY KEY, api_key TEXT, error_type TEXT, "
                       "error_message TEXT, context %s, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)" % context_type)
    mid = 'c' * 32
    await conn.execute("INSERT INTO master_closes (master_trade_id, symbol, side, reason, master_closed_ms) "
                       "VALUES ($1, 'ADA/USDT', 'BUY', 'time_exit', 1)", mid)
    uid = await conn.fetchval("INSERT INTO follower_users (api_key, email) VALUES ('nk_t', 't') RETURNING id")

    async def row(hours, status='open', signal_id=None):
        return await conn.fetchval(
            "INSERT INTO open_positions (user_id, signal_id, entry_order_id, symbol, hl_coin, side, quantity, "
            "leverage, entry_fill_price, target_tp, target_sl, opened_at, status) VALUES ($1, $2, '1', 'ADA/USDT', "
            "'ADA', 'BUY', 1, 5, 0.5, 0.55, 0.45, NOW() - make_interval(hours => $3), $4) RETURNING id",
            uid, signal_id, hours, status)

    async def found():
        return [r['id'] for r in await conn.fetch(pg.SQL_PAST_MAX_HOLD)]

    old = await row(171)
    await row(169)
    await row(200, status='closed')
    await row(200, signal_id=await signal(conn, 'closed', 10, mid))
    assert await found() == [old]

    async def alarmed(row_id, hours_ago):
        await conn.execute("INSERT INTO error_logs (error_type, context, created_at) VALUES "
                           "('GUARDIAN_T1_ROW_PAST_MAX_HOLD', $1, NOW() - make_interval(hours => $2))",
                           json.dumps({'row': str(row_id), 'coin': 'ADA'}), hours_ago)
    await alarmed(old * 10, 1)                      # another row whose id starts the same
    assert await found() == [old]
    await alarmed(old, 25)
    assert await found() == [old]
    await alarmed(old, 1)
    assert await found() == []


async def test_a_guardian_sale_is_counted_idempotently_and_clears_an_unfilled_hint(conn):
    uid = await conn.fetchval("INSERT INTO follower_users (api_key, email) VALUES ('nk_s', 's') RETURNING id")
    rid = await conn.fetchval(
        "INSERT INTO open_positions (user_id, entry_order_id, symbol, hl_coin, side, quantity, leverage, "
        "entry_fill_price, target_tp, target_sl, opened_at, status, exit_hint) VALUES ($1, '1', 'ADA/USDT', 'ADA', "
        "'BUY', 1000, 5, 0.5, 0.55, 0.45, NOW(), 'open', 'TIME') RETURNING id", uid)

    async def row():
        got = await conn.fetchrow("SELECT close_fill_qty, exit_hint FROM open_positions WHERE id = $1", rid)
        return got['close_fill_qty'], got['exit_hint']

    assert await conn.fetchval(pg.SQL_SOLD_BEFORE, rid) is None
    for _ in range(2):
        await conn.execute(pg.SQL_ROW_SOLD, rid, Decimal('600'))
        assert await row() == (600, None)
    await conn.execute("UPDATE open_positions SET exit_hint = 'LEADER'")
    await conn.execute(pg.SQL_ROW_SOLD, rid, Decimal('900'))
    assert await row() == (900, 'LEADER')


async def test_seconds_left_in_a_users_acknowledgment_window(conn):
    await conn.execute(str(CreateTable(fm.SignalDelivery.__table__).compile(dialect=postgresql.dialect())))
    uid = await conn.fetchval("INSERT INTO follower_users (api_key, email) VALUES ('nk_a', 'a') RETURNING id")
    assert await conn.fetchval(pg.SQL_ACK_LEFT, uid) is None
    sid = await signal(conn, 'x', 500)
    await conn.execute("INSERT INTO signal_deliveries (signal_id, user_id, acknowledged_at) VALUES ($1, $2, "
                       "NOW() - make_interval(secs => 100))", sid, uid)
    assert 75 < float(await conn.fetchval(pg.SQL_ACK_LEFT, uid)) <= 80
    assert await conn.fetchval(pg.SQL_ACK_LEFT, uid + 1) is None
    # a stamp in the future is not recent: it must not keep the guardian off the account for years
    other = await conn.fetchval("INSERT INTO follower_users (api_key, email) VALUES ('nk_f', 'f') RETURNING id")
    await conn.execute("INSERT INTO signal_deliveries (signal_id, user_id, acknowledged_at) VALUES ($1, $2, "
                       "NOW() + INTERVAL '1 year')", sid, other)
    assert await conn.fetchval(pg.SQL_ACK_LEFT, other) is None
    assert await conn.fetchval(pg.SQL_BUSY, other, None) is False
    assert await conn.fetchval(pg.SQL_BUSY, uid, None) is True


async def test_hold_rows_and_the_max_hold_by_kind(conn):
    await conn.execute("CREATE TABLE error_logs (id SERIAL PRIMARY KEY, api_key TEXT, error_type TEXT, "
                       "error_message TEXT, context TEXT, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)")
    uid = await conn.fetchval("INSERT INTO follower_users (api_key, email) VALUES ('nk_h', 'h') RETURNING id")

    async def row(kind, status):
        return await conn.fetchval(
            "INSERT INTO open_positions (user_id, entry_order_id, symbol, hl_coin, side, quantity, leverage, "
            "entry_fill_price, target_sl, opened_at, status, kind) VALUES ($1, '1', 'BNB/USDT', 'BNB', 'BUY', 1, 5, "
            "600, 570, NOW() - INTERVAL '200 hours', $2, $3) RETURNING id", uid, status, kind)
    ids = {(k, s): await row(k, s) for k in ('hold', 't1') for s in ('open', 'needs_recovery', 'closed')}
    assert sorted(r['id'] for r in await conn.fetch(pg.SQL_HOLD_ROWS)) == sorted(
        [ids['hold', 'open'], ids['hold', 'needs_recovery']])
    assert [r['id'] for r in await conn.fetch(pg.SQL_PAST_MAX_HOLD)] == [ids['t1', 'open']]
    assert {r['kind'] for r in await conn.fetch(pg.SQL_USER_ROWS, uid)} == {'hold', 't1'}
