"""
The entry statements against a real Postgres: what the fake pool cannot prove (parameter types, the advisory lock,
read-committed visibility, the stamp order). OUTSIDE the gate list; run once before a push:

    TEST_DATABASE_URL=postgresql://... pytest tests/test_entry_sql_pg.py      # asyncpg 0.29.0

Use a THROWAWAY database, never production. Each test works in its own schema and drops it afterwards.
"""
import asyncio
import os
import uuid
from datetime import datetime

import pytest
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from tests.fakes import fake_hl  # noqa: F401  (installs the SDK stubs before htl is imported)

import follower_models as fm
import hosted_trading_loop as htl
import position_guardian as pg

URL = os.getenv('TEST_DATABASE_URL')
pytestmark = pytest.mark.skipif(not URL, reason='TEST_DATABASE_URL not set')


@pytest.fixture
async def pool():
    import asyncpg
    schema = 'hle_test_' + uuid.uuid4().hex[:12]
    admin = await asyncpg.connect(URL)
    await admin.execute('CREATE SCHEMA %s' % schema)
    pool = await asyncpg.create_pool(URL, min_size=2, max_size=4, server_settings={'search_path': schema})
    try:
        async with pool.acquire() as conn:
            for model in (fm.User, fm.Signal, fm.SignalDelivery, fm.OpenPosition):
                await conn.execute(str(CreateTable(model.__table__).compile(dialect=postgresql.dialect())))
        yield pool
    finally:
        await pool.close()
        await admin.execute('DROP SCHEMA %s CASCADE' % schema)
        await admin.close()


async def seed(pool, signals=1):
    """(user_id, [(signal_pk, delivery_id)])"""
    async with pool.acquire() as conn:
        uid = await conn.fetchval("INSERT INTO follower_users (api_key, email) VALUES ('nk_t', 't@example.com') "
                                  "RETURNING id")
        out = []
        for n in range(signals):
            sig = await conn.fetchval(
                "INSERT INTO signals (signal_id, action, symbol, entry_price, stop_loss, take_profit) "
                "VALUES ($1, 'BUY', 'ADA/USDT', 0.5, 0.45, 0.55) RETURNING id", 'sig-%d' % n)
            d = await conn.fetchval("INSERT INTO signal_deliveries (signal_id, user_id, acknowledged) "
                                    "VALUES ($1, $2, false) RETURNING id", sig, uid)
            out.append((sig, d))
    return uid, out


def entry_loop(pool):
    loop = htl.HostedTradingLoop.__new__(htl.HostedTradingLoop)   # only the two SQL methods are used
    loop.db_pool = pool
    return loop


def pre_row(loop, uid, n, delivery_id):
    return loop._write_pre_row({'id': uid}, {'signal_id': 'sig-%d' % n, 'symbol': 'ADA/USDT',
                                             'delivery_id': delivery_id},
                               'ADA', 'BUY', 4000.0, 5.0, 0.5, 0.55, 0.45)


async def test_only_one_ack_returns_an_id(pool):
    uid, [(_, delivery)] = await seed(pool)
    async with pool.acquire() as a, pool.acquire() as b:
        got = await asyncio.gather(a.fetchval(htl.SQL_ACK_DELIVERY, delivery),
                                   b.fetchval(htl.SQL_ACK_DELIVERY, delivery))
    assert sorted(got, key=str) == sorted([delivery, None], key=str)


async def test_second_pre_row_waits_for_the_lock_and_sees_the_first(pool):
    uid, [(sig, first), (_, second)] = await seed(pool, signals=2)
    loop = entry_loop(pool)
    async with pool.acquire() as conn:
        for d in (first, second):
            assert await conn.fetchval(htl.SQL_ACK_DELIVERY, d) == d
        async with conn.transaction(isolation='read_committed'):
            await conn.execute(htl.SQL_ENTRY_LOCK, uid)
            waiting = asyncio.ensure_future(pre_row(loop, uid, 1, second))
            done, _ = await asyncio.wait({waiting}, timeout=1.0)
            assert not done, 'the second pre-row did not wait for the advisory lock'
            assert await conn.fetchval(htl.SQL_ACK_TOUCH, first) == first
            row_id = await conn.fetchval(htl.SQL_PRE_ROW, uid, sig, 'ADA/USDT', 'ADA', 'BUY', 4000.0, 5.0, 0.5,
                                         0.55, 0.45)
    got, blocker = await asyncio.wait_for(waiting, 10)
    assert got is None and blocker['id'] == row_id and blocker['released'] is True
    async with pool.acquire() as conn:
        d = await conn.fetchrow('SELECT acknowledged, acknowledged_at, executed FROM signal_deliveries WHERE id = $1',
                                second)
    assert tuple(d) == (False, None, False)


async def test_stamp_order_and_the_busy_query(pool):
    uid, [(_, delivery)] = await seed(pool)
    async with pool.acquire() as conn:
        await conn.fetchval(htl.SQL_ACK_DELIVERY, delivery)
    row_id, blocker = await pre_row(entry_loop(pool), uid, 0, delivery)
    assert blocker is None
    async with pool.acquire() as conn:
        acked, opened = await conn.fetchrow(
            'SELECT d.acknowledged_at, p.opened_at FROM signal_deliveries d, open_positions p '
            'WHERE d.id = $1 AND p.id = $2', delivery, row_id)
        assert acked > opened
        assert await conn.fetchval(pg.SQL_BUSY, uid, opened) is True


async def test_every_row_statement_takes_the_real_argument_types(pool):
    uid, [(sig, delivery)] = await seed(pool)
    loop = entry_loop(pool)
    async with pool.acquire() as conn:
        await conn.fetchval(htl.SQL_ACK_DELIVERY, delivery)
    row_id, _ = await pre_row(loop, uid, 0, delivery)
    async with pool.acquire() as conn:
        assert (await conn.fetchrow(htl.SQL_ENTRY_BLOCKER, uid, None, 'BTC'))['id'] == row_id     # NULL signal
        await conn.execute(pg.SQL_ROW_ENTRY, row_id, '555')
        assert await conn.fetchval('SELECT entry_order_id FROM open_positions WHERE id = $1', row_id) == '555'
        assert await conn.fetchval(htl.SQL_RECOVER, row_id, '555', None, '9', 2000.0, None) == row_id
        assert await conn.fetchval(htl.SQL_PROMOTE, row_id, '555', None, '9', 2000.0, 0.5,
                                   datetime.utcnow()) == row_id
        row = await conn.fetchrow('SELECT * FROM open_positions WHERE id = $1', row_id)
        assert (row['status'], row['sl_order_id'], row['tp_order_id'], row['quantity']) == ('open', '9', None, 2000.0)
        await conn.execute("UPDATE open_positions SET status = 'needs_recovery', entry_order_id = 'pending-entry' "
                           "WHERE id = $1", row_id)
        await conn.execute(htl.SQL_NOT_ENTERED, row_id)
        row = await conn.fetchrow('SELECT status, entry_order_id FROM open_positions WHERE id = $1', row_id)
        assert tuple(row) == ('closed_manual', 'not-entered')
        assert await conn.fetchrow(htl.SQL_ENTRY_BLOCKER, uid, sig, 'ADA') is None
        assert await conn.fetchval(htl.SQL_PROMOTE, row_id, '555', None, None, 1.0, 0.5, datetime.utcnow()) is None
        assert await conn.fetchval(
            "SELECT COUNT(*) FROM open_positions WHERE user_id = $1 AND signal_id = $2 "
            "AND entry_order_id <> 'not-entered'", uid, sig) == 0
        await conn.execute(htl.SQL_ACK_RELEASE, delivery)
        assert await conn.fetchval(htl.SQL_ACK_TOUCH, delivery) is None
