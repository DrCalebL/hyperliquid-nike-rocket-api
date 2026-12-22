"""
The monitor's statements against a real Postgres. OUTSIDE the gate list; run once before a push:

    TEST_DATABASE_URL=postgresql://... pytest tests/test_monitor_sql_pg.py      # asyncpg 0.29.0

Use a THROWAWAY database, never production. Each test works in its own schema and drops it afterwards.
"""
import asyncio
import os
import uuid
from datetime import datetime

import pytest
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from tests.fakes import fake_hl  # noqa: F401  (installs the SDK stubs before position_monitor is imported)

import follower_models as fm
import position_monitor as pm

URL = os.getenv('TEST_DATABASE_URL')
pytestmark = pytest.mark.skipif(not URL, reason='TEST_DATABASE_URL not set')


@pytest.fixture
async def pool():
    import asyncpg
    schema = 'hlm_test_' + uuid.uuid4().hex[:12]
    admin = await asyncpg.connect(URL)
    await admin.execute('CREATE SCHEMA %s' % schema)
    pool = await asyncpg.create_pool(URL, min_size=2, max_size=4, server_settings={'search_path': schema})
    try:
        async with pool.acquire() as conn:
            for model in (fm.User, fm.Signal, fm.SignalDelivery, fm.OpenPosition, fm.CloseJob, fm.Trade,
                          fm.PositionFill, fm.HoldSitout):
                await conn.execute(str(CreateTable(model.__table__).compile(dialect=postgresql.dialect())))
        yield pool
    finally:
        await pool.close()
        await admin.execute('DROP SCHEMA %s CASCADE' % schema)
        await admin.close()


async def seed(pool):
    async with pool.acquire() as conn:
        uid = await conn.fetchval("INSERT INTO follower_users (api_key, email, hl_private_key_encrypted) "
                                  "VALUES ('nk_t', 't@example.com', 'x') RETURNING id")
        rid = await conn.fetchval(
            "INSERT INTO open_positions (user_id, entry_order_id, symbol, hl_coin, side, quantity, leverage, "
            "entry_fill_price, target_tp, target_sl, opened_at, status) VALUES ($1, '500', 'ADA/USDT', 'ADA', 'BUY', "
            "100, 5, 0.5, 0.55, 0.45, NOW(), 'open') RETURNING id", uid)
        return dict(await conn.fetchrow("SELECT * FROM open_positions WHERE id = $1", rid))


def record(pool, row):
    return pm.record_close(pool, row, 'sig', 0.45, 100.0, -5.004, 'SL', datetime.utcnow())


async def totals(pool):
    async with pool.acquire() as conn:
        return (await conn.fetchval("SELECT COUNT(*) FROM trades"),
                await conn.fetchval("SELECT current_cycle_profit FROM follower_users"),
                await conn.fetchval("SELECT status FROM open_positions"))


async def test_two_recorders_at_once_add_one_trade(pool):
    row = await seed(pool)
    assert sorted(await asyncio.gather(record(pool, row), record(pool, row))) == ['not_open', 'recorded']
    assert await totals(pool) == (1, -5.0, 'closed')


async def test_a_failure_after_the_insert_rolls_everything_back(pool, monkeypatch):
    row = await seed(pool)
    monkeypatch.setattr(pm, 'SQL_USER_TOTALS', 'UPDATE follower_users SET no_such_column = $1 WHERE id = $2')
    with pytest.raises(Exception):
        await record(pool, row)
    assert await totals(pool) == (0, None, 'open')     # untouched: seed() leaves the profit NULL


async def test_an_existing_trade_ends_the_row_and_adds_nothing(pool):
    row = await seed(pool)
    await record(pool, row)
    async with pool.acquire() as conn:
        await conn.execute("UPDATE open_positions SET status = 'open'")
    assert await record(pool, row) == 'duplicate'
    assert await totals(pool) == (1, -5.0, 'closed')


async def test_the_read_statements_run(pool):
    row = await seed(pool)
    async with pool.acquire() as conn:
        assert (await conn.fetchrow(pm.SQL_EXIT_LABEL, row['id']))['job_busy'] is None
        assert await conn.fetchval(pm.SQL_PRE_ROW_TIME, 1, row['user_id']) is None
        assert [r['last_fill'] for r in await conn.fetch(pm.SQL_SCAN_USERS)] == [None]
        assert await conn.fetchval(pm.SQL_END_ROW, row['id'], 'needs_review') == row['id']


@pytest.mark.parametrize('marker', ['pending-entry', 'unknown', 'unknown-after-exception'])
async def test_the_guardian_settles_hands_over_and_ends_only_recovery_rows(pool, marker):
    import position_guardian as pg
    row = await seed(pool)
    rid = row['id']

    async def now():
        return tuple(await conn.fetchrow("SELECT status, entry_order_id, quantity::float8, entry_fill_price::float8 "
                                         "FROM open_positions WHERE id = $1", rid))
    async with pool.acquire() as conn:
        for sql, args in ((pg.SQL_ROW_SETTLED, ('77', 90.0, 0.51)), (pg.SQL_ROW_HANDOVER, ('77', 90.0, 0.51)),
                          (pg.SQL_ROW_NOT_ENTERED, ())):
            await conn.execute(sql, rid, *args)
            assert await now() == ('open', '500', 100.0, 0.5)                 # an open row is never touched
        await conn.execute("UPDATE open_positions SET status = 'needs_recovery', entry_order_id = $2 WHERE id = $1",
                           rid, marker)
        await conn.execute(pg.SQL_ROW_SETTLED, rid, '77', 90.0, None)
        assert await now() == ('needs_recovery', '77', 90.0, 0.5)             # no price read: the row's is kept
        await conn.execute(pg.SQL_ROW_NOT_ENTERED, rid)
        assert (await now())[0] == 'needs_recovery'                           # a real entry id is never "not entered"
        await conn.execute(pg.SQL_ROW_HANDOVER, rid, '77', 80.0, 0.52)
        assert await now() == ('open', '77', 80.0, 0.52)
        await conn.execute("UPDATE open_positions SET status = 'needs_recovery', entry_order_id = $2 WHERE id = $1",
                           rid, marker)
        await conn.execute(pg.SQL_ROW_NOT_ENTERED, rid)
        assert (await now())[:2] == ('closed_manual', 'not-entered')


async def test_a_sitout_is_written_once_per_leader_trade(pool):
    row = await seed(pool)
    async with pool.acquire() as conn:
        sid = await conn.fetchval(
            "INSERT INTO signals (signal_id, action, symbol, entry_price, stop_loss, leverage, master_trade_id) "
            "VALUES ('h1', 'BUY', 'BNB/USDT', 600, 570, 5, 'm1') RETURNING id")
        bare = await conn.fetchval(
            "INSERT INTO signals (signal_id, action, symbol, entry_price, stop_loss, leverage) "
            "VALUES ('h2', 'BUY', 'BNB/USDT', 600, 570, 5) RETURNING id")
        for reason in ('STOPPED_OUT', 'NEEDS_REVIEW'):
            await conn.execute(pm.SQL_SITOUT, row['user_id'], sid, reason)
        await conn.execute(pm.SQL_SITOUT, row['user_id'], bare, 'STOPPED_OUT')      # no leader trade: nothing
        await conn.execute(pm.SQL_SITOUT, row['user_id'], None, 'STOPPED_OUT')
        assert [(r['master_trade_id'], r['reason']) for r in await conn.fetch("SELECT * FROM hold_sitouts")] == [
            ('m1', 'STOPPED_OUT')]
        got = await conn.fetchrow(pm.SQL_EXIT_LABEL, row['id'])
        assert (got['close_job_fill_qty'], got['job_busy']) == (None, None)
