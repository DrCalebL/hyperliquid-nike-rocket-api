"""
The late-close sweep against a real Postgres. OUTSIDE the gate list; run once before a push:

    TEST_DATABASE_URL=postgresql://... pytest tests/test_close_sweep_sql_pg.py      # asyncpg 0.29.0

Use a THROWAWAY database, never production. Each test works in its own schema and drops it afterwards.
"""
import os
import uuid

import pytest
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from tests.fakes import fake_hl  # noqa: F401  (installs the SDK stubs before hosted_trading_loop is imported)

import follower_models as fm
import hosted_trading_loop as htl
import position_guardian as pg

URL = os.getenv('TEST_DATABASE_URL')
pytestmark = pytest.mark.skipif(not URL, reason='TEST_DATABASE_URL not set')


@pytest.fixture
async def conn():
    import asyncpg
    schema = 'hlc_test_' + uuid.uuid4().hex[:12]
    admin = await asyncpg.connect(URL)
    await admin.execute('CREATE SCHEMA %s' % schema)
    conn = await asyncpg.connect(URL, server_settings={'search_path': schema})
    try:
        for model in (fm.User, fm.Signal, fm.OpenPosition, fm.MasterClose, fm.CloseJob):
            await conn.execute(str(CreateTable(model.__table__).compile(dialect=postgresql.dialect())))
        yield conn
    finally:
        await conn.close()
        await admin.execute('DROP SCHEMA %s CASCADE' % schema)
        await admin.close()


async def test_the_sweep_adds_one_pending_job_per_active_row_of_a_closed_trade(conn):
    mid = 'a' * 32
    uid = await conn.fetchval("INSERT INTO follower_users (api_key, email) VALUES ('nk_t', 't') RETURNING id")
    signal = await conn.fetchval(
        "INSERT INTO signals (signal_id, action, symbol, entry_price, stop_loss, take_profit, leverage, "
        "master_trade_id) VALUES ('s1', 'BUY', 'ADA/USDT', 0.5, 0.45, 0.55, 5, $1) RETURNING id", mid)
    await conn.execute("INSERT INTO master_closes (master_trade_id, symbol, side, reason, master_closed_ms) "
                       "VALUES ($1, 'ADA/USDT', 'BUY', 'time_exit', 1)", mid)
    rows = {}
    for status in ('open', 'needs_recovery', 'closed'):
        rows[status] = await conn.fetchval(
            "INSERT INTO open_positions (user_id, signal_id, entry_order_id, symbol, hl_coin, side, quantity, "
            "leverage, entry_fill_price, target_tp, target_sl, opened_at, status) VALUES ($1, $2, '1', 'ADA/USDT', "
            "'ADA', 'BUY', 1, 5, 0.5, 0.55, 0.45, NOW(), $3) RETURNING id", uid, signal, status)
    await conn.execute(htl.SQL_LATE_CLOSE_SWEEP)
    await conn.execute(htl.SQL_LATE_CLOSE_SWEEP)
    jobs = await conn.fetch("SELECT position_id, user_id, master_trade_id, status, attempts, created_at "
                            "FROM close_jobs ORDER BY position_id")
    assert [j['position_id'] for j in jobs] == sorted([rows['open'], rows['needs_recovery']])
    assert all((j['user_id'], j['master_trade_id'], j['status'], j['attempts']) == (uid, mid, 'pending', 0)
               and j['created_at'] is not None for j in jobs)
    await conn.execute("UPDATE close_jobs SET status = 'done'")
    await conn.execute(htl.SQL_LATE_CLOSE_SWEEP)
    assert await conn.fetchval("SELECT COUNT(*) FROM close_jobs WHERE status = 'done'") == 2


async def test_the_guardians_close_job_queries_cover_deferred_jobs(conn):
    """SQL_CLOSE_BUSY / SQL_CLOSE_WAITING / SQL_CLOSE_JOB_START on a real Postgres."""
    mid = 'b' * 32
    uid = await conn.fetchval("INSERT INTO follower_users (api_key, email) VALUES ('nk_u', 'u') RETURNING id")
    await conn.execute("INSERT INTO master_closes (master_trade_id, symbol, side, reason, master_closed_ms) "
                       "VALUES ($1, 'ADA/USDT', 'BUY', 'time_exit', 1)", mid)
    pid = await conn.fetchval(
        "INSERT INTO open_positions (user_id, entry_order_id, symbol, hl_coin, side, quantity, leverage, "
        "entry_fill_price, target_tp, target_sl, opened_at, status) VALUES ($1, '1', 'ADA/USDT', 'ADA', 'BUY', 1, 5, "
        "0.5, 0.55, 0.45, NOW(), 'needs_recovery') RETURNING id", uid)
    await conn.execute("INSERT INTO close_jobs (position_id, user_id, master_trade_id, status, attempts, last_error, "
                       "created_at, updated_at) VALUES ($1, $2, $3, 'deferred', 0, 'x', NOW(), NOW())", pid, uid, mid)

    async def both():
        return (await conn.fetchval(pg.SQL_CLOSE_BUSY, uid, None), await conn.fetchval(pg.SQL_CLOSE_WAITING, pid))
    assert await both() == (False, False)                  # the recovery lane stays free
    await conn.execute(htl.SQL_CLOSE_JOB_START, pid)
    assert await both() == (False, False)
    await conn.execute("UPDATE open_positions SET status = 'open'")
    assert await both() == (True, True)                    # an attempt running on an open row
    await conn.execute("UPDATE close_jobs SET last_error = 'x'")
    assert await both() == (False, True)
    await conn.execute("UPDATE close_jobs SET pending_cloid = '0x1'")
    assert await both() == (True, True)


async def test_a_close_job_is_busy_for_its_own_coin_only(conn):
    mid = 'd' * 32
    uid = await conn.fetchval("INSERT INTO follower_users (api_key, email) VALUES ('nk_c', 'c') RETURNING id")
    for coin, symbol in (('BNB', 'BNB/USDT'), (None, 'ADA/USDT')):
        pid = await conn.fetchval(
            "INSERT INTO open_positions (user_id, entry_order_id, symbol, hl_coin, side, quantity, leverage, "
            "entry_fill_price, target_sl, opened_at, status) VALUES ($1, '1', $2, $3, 'BUY', 1, 5, 1, 0.5, NOW(), "
            "'open') RETURNING id", uid, symbol, coin)
        await conn.execute("INSERT INTO close_jobs (position_id, user_id, master_trade_id, status, attempts, "
                           "pending_cloid, created_at, updated_at) VALUES ($1, $2, $3, 'pending', 0, '0x1', NOW(), "
                           "NOW())", pid, uid, mid)

        async def busy():
            return [await conn.fetchval(pg.SQL_CLOSE_BUSY, uid, c) for c in ('BNB', 'ADA', None)]
        assert await busy() == ([True, False, True] if coin else [True, True, True])   # no hl_coin: the symbol's
