"""
The entry statements against a real Postgres: what the fake pool cannot prove (parameter types, the advisory lock,
read-committed visibility, the stamp order). OUTSIDE the gate list; run once before a push:

    TEST_DATABASE_URL=postgresql://... pytest tests/test_entry_sql_pg.py      # asyncpg 0.29.0

Use a THROWAWAY database, never production. Each test works in its own schema and drops it afterwards.
"""
import asyncio
import os
import uuid
from datetime import datetime, timedelta
from decimal import Decimal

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
            for model in (fm.User, fm.Signal, fm.SignalDelivery, fm.OpenPosition, fm.MasterClose,
                          fm.CloseJob):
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
                "INSERT INTO signals (signal_id, action, symbol, entry_price, stop_loss, take_profit, created_at) "
                "VALUES ($1, 'BUY', 'ADA/USDT', 0.5, 0.45, 0.55, NOW()) RETURNING id", 'sig-%d' % n)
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
        assert await conn.fetchval('SELECT entry_cloids FROM open_positions WHERE id = $1', row_id) is True
        [lane] = await conn.fetch(pg.SQL_LANE_ROWS)
        assert lane['entry_cloids'] is True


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


async def claim(pool, delivery):
    async with pool.acquire() as conn:
        return await conn.fetchval(htl.SQL_ACK_DELIVERY, delivery)


async def test_blocker_sees_open_rows_by_coin_and_returns_the_same_signal_first(pool):
    uid, [(sig, delivery), (other_sig, _)] = await seed(pool, signals=2)
    await claim(pool, delivery)
    row_id, _ = await pre_row(entry_loop(pool), uid, 0, delivery)
    async with pool.acquire() as conn:
        await conn.fetchval(htl.SQL_PROMOTE, row_id, '555', '8', '9', 1.0, 0.5, datetime.utcnow())
        assert (await conn.fetchrow(htl.SQL_ENTRY_BLOCKER, uid, other_sig, 'ADA'))['id'] == row_id
        assert await conn.fetchrow(htl.SQL_ENTRY_BLOCKER, uid, other_sig, 'BTC') is None
        newer = await conn.fetchval(htl.SQL_PRE_ROW, uid, other_sig, 'BTC/USDT', 'BTC', 'BUY', 1.0, 5.0, 0.5,
                                    0.55, 0.45)
        assert (await conn.fetchrow(htl.SQL_ENTRY_BLOCKER, uid, sig, 'ADA'))['id'] == row_id
        assert (await conn.fetchrow(htl.SQL_ENTRY_BLOCKER, uid, other_sig, 'ADA'))['id'] == newer


async def test_an_old_claim_is_restamped_after_the_pre_rows_opened_at(pool):
    uid, [(_, delivery)] = await seed(pool)
    await claim(pool, delivery)
    await asyncio.sleep(6)
    row_id, _ = await pre_row(entry_loop(pool), uid, 0, delivery)
    async with pool.acquire() as conn:
        assert await conn.fetchval(
            'SELECT d.acknowledged_at > p.opened_at FROM signal_deliveries d, open_positions p '
            'WHERE d.id = $1 AND p.id = $2', delivery, row_id) is True


async def test_promotion_and_recover_write_opened_at_and_the_leg_ids(pool):
    uid, [(_, delivery)] = await seed(pool)
    await claim(pool, delivery)
    row_id, _ = await pre_row(entry_loop(pool), uid, 0, delivery)
    opened = datetime.utcnow() - timedelta(hours=1)
    sql = 'SELECT status, opened_at, sl_order_id, tp_order_id FROM open_positions WHERE id = $1'
    async with pool.acquire() as conn:
        assert await conn.fetchval('SELECT status FROM open_positions WHERE id = $1', row_id) == 'needs_recovery'
        assert await conn.fetchval(htl.SQL_PROMOTE, row_id, '555', '8', '9', 1.0, 0.5, opened) == row_id
        assert tuple(await conn.fetchrow(sql, row_id)) == ('open', opened, '9', '8')
        assert await conn.fetchval(htl.SQL_RECOVER, row_id, '555', None, None, 1.0, None) == row_id
        row = await conn.fetchrow(sql, row_id)
        assert (row['status'], row['sl_order_id'], row['tp_order_id']) == ('needs_recovery', '9', '8')
        assert row['opened_at'] > opened + timedelta(minutes=30)


async def test_recover_without_a_real_oid_keeps_the_marker_and_opened_at(pool):
    uid, [(_, delivery)] = await seed(pool)
    await claim(pool, delivery)
    row_id, _ = await pre_row(entry_loop(pool), uid, 0, delivery)
    sql = 'SELECT status, entry_order_id, opened_at, sl_order_id FROM open_positions WHERE id = $1'
    async with pool.acquire() as conn:
        opened = await conn.fetchval('SELECT opened_at FROM open_positions WHERE id = $1', row_id)
        assert await conn.fetchval(htl.SQL_RECOVER, row_id, None, None, '9', 1.0, None) == row_id
        assert tuple(await conn.fetchrow(sql, row_id)) == ('needs_recovery', 'pending-entry', opened, '9')
        await conn.execute(htl.SQL_NOT_ENTERED, row_id)
        assert await conn.fetchval(htl.SQL_RECOVER, row_id, None, None, None, 1.0, None) == row_id
        assert await conn.fetchval('SELECT entry_order_id FROM open_positions WHERE id = $1', row_id) == 'pending-entry'
        assert await conn.fetchval(htl.SQL_RECOVER, row_id, '555', None, None, 1.0, None) == row_id
        row = await conn.fetchrow(sql, row_id)
        assert row['entry_order_id'] == '555' and row['opened_at'] > opened


async def test_release_clears_the_stamp(pool):
    uid, [(_, delivery)] = await seed(pool)
    await claim(pool, delivery)
    async with pool.acquire() as conn:
        await conn.execute(htl.SQL_ACK_RELEASE, delivery)
        row = await conn.fetchrow('SELECT acknowledged, acknowledged_at, executed_at FROM signal_deliveries '
                                  'WHERE id = $1', delivery)
    assert tuple(row) == (False, None, None)


async def test_claim_refused_for_an_old_signal_and_for_a_needs_recovery_row(pool):
    uid, [(sig, delivery), (_, second)] = await seed(pool, signals=2)
    async with pool.acquire() as conn:
        await conn.execute("UPDATE signals SET created_at = NOW() - INTERVAL '16 minutes' WHERE id = $1", sig)
    assert await claim(pool, delivery) is None
    async with pool.acquire() as conn:
        assert await conn.fetchrow(htl.SQL_WAITING_ROW, uid) is None
        row_id = await conn.fetchval(htl.SQL_PRE_ROW, uid, None, 'ADA/USDT', 'ADA', 'BUY', 1.0, 5.0, 0.5, 0.55, 0.45)
        assert (await conn.fetchrow(htl.SQL_WAITING_ROW, uid))['id'] == row_id
    assert await claim(pool, second) is None
    async with pool.acquire() as conn:
        assert await conn.fetchval('SELECT acknowledged_at FROM signal_deliveries WHERE id = $1', second) is None


async def test_a_trade_the_master_closed_gets_no_pre_row(pool):
    uid, [(sig, delivery)] = await seed(pool)
    await claim(pool, delivery)
    async with pool.acquire() as conn:
        await conn.execute('UPDATE signals SET master_trade_id = $2 WHERE id = $1', sig, 'a' * 32)
        await conn.execute("INSERT INTO master_closes (master_trade_id, symbol, side, reason, master_closed_ms) "
                           "VALUES ($1, 'ADA/USDT', 'BUY', 'time_exit', 1)", 'a' * 32)
    assert await pre_row(entry_loop(pool), uid, 0, delivery) == (None, {'master_closed': True})
    async with pool.acquire() as conn:
        assert await conn.fetchval('SELECT COUNT(*) FROM open_positions') == 0


async def test_the_lanes_queries_see_a_fresh_pre_row(pool):
    uid, [(_, delivery)] = await seed(pool)
    await claim(pool, delivery)
    row_id, _ = await pre_row(entry_loop(pool), uid, 0, delivery)
    async with pool.acquire() as conn:
        [row] = await conn.fetch(pg.SQL_LANE_ROWS)
        assert (row['id'], row['entry_order_id'], row['status']) == (row_id, 'pending-entry', 'needs_recovery')
        assert await conn.fetchval(pg.SQL_BUSY, uid, row['opened_at']) is True


async def test_an_abandoned_pre_row_transaction_leaves_nothing_behind(pool, monkeypatch):
    uid, [(_, delivery)] = await seed(pool)
    await claim(pool, delivery)
    loop = entry_loop(pool)
    monkeypatch.setattr(htl, 'DB_STEP_TIMEOUT_S', 1.0)
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(htl.SQL_ENTRY_LOCK, uid)
            with pytest.raises(TimeoutError):
                await htl._bounded(pre_row(loop, uid, 0, delivery))
    await asyncio.sleep(1)
    async with pool.acquire() as conn:
        assert await conn.fetchval('SELECT COUNT(*) FROM open_positions') == 0
    row_id, blocker = await asyncio.wait_for(pre_row(loop, uid, 0, delivery), 10)
    assert row_id is not None and blocker is None


async def test_the_pre_row_transaction_bounds_itself(pool, monkeypatch):
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(htl.SQL_SET_IDLE_TIMEOUT)
            await conn.execute(htl.SQL_SET_LOCK_TIMEOUT)
            assert await conn.fetchval("SELECT current_setting('idle_in_transaction_session_timeout')") == '30s'
            assert await conn.fetchval("SELECT current_setting('lock_timeout')") == '10s'
    import asyncpg
    uid, [(_, delivery)] = await seed(pool)
    await claim(pool, delivery)
    monkeypatch.setattr(htl, 'SQL_SET_LOCK_TIMEOUT', htl.SQL_SET_LOCK_TIMEOUT.replace('10s', '1s'))
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(htl.SQL_ENTRY_LOCK, uid)
            with pytest.raises(asyncpg.exceptions.LockNotAvailableError):
                await asyncio.wait_for(pre_row(entry_loop(pool), uid, 0, delivery), 10)


async def test_the_poll_names_the_row_a_user_waits_for(pool):
    uid, _ = await seed(pool)
    loop = entry_loop(pool)
    async with pool.acquire() as conn:
        await conn.execute('UPDATE follower_users SET agent_active = true, credentials_set = true, '
                           'access_granted = true WHERE id = $1', uid)
    [pending] = await loop.get_pending_signals_batched()
    assert pending['waiting_row_id'] is None
    async with pool.acquire() as conn:
        row_id = await conn.fetchval(htl.SQL_PRE_ROW, uid, None, 'ADA/USDT', 'ADA', 'BUY', 1.0, 5.0, 0.5, 0.55, 0.45)
    [pending] = await loop.get_pending_signals_batched()
    assert pending['waiting_row_id'] == row_id


async def test_close_order_is_committed_once_and_its_fill_added_once(pool):
    """ATTACK 1 (close jobs): pending set only when none is outstanding; the clear and the fill are one step."""
    uid, _ = await seed(pool)
    cloid = '0x' + '4e52484c' + '0' * 24
    async with pool.acquire() as conn:
        rid = await conn.fetchval(htl.SQL_PRE_ROW, uid, None, 'ADA/USDT', 'ADA', 'BUY', 100.0, 5.0, 0.5, 0.55, 0.45)
        await conn.execute("INSERT INTO close_jobs (position_id, user_id, master_trade_id, status, attempts) "
                           "VALUES ($1, $2, 'm', 'pending', 0)", rid, uid)
        stale, none = Decimal('5'), Decimal('0')
        assert await conn.fetchval(htl.SQL_CLOSE_PENDING_SET, rid, cloid, Decimal('100'), stale) is None
        assert await conn.fetchval(htl.SQL_CLOSE_PENDING_SET, rid, cloid, Decimal('100'), none) == rid
        assert await conn.fetchval(htl.SQL_CLOSE_PENDING_SET, rid, cloid, Decimal('100'), none) is None
    await htl.record_close_fill(pool, rid, cloid, 100.0)
    await htl.record_close_fill(pool, rid, cloid, 100.0)
    async with pool.acquire() as conn:
        assert await conn.fetchval('SELECT close_fill_qty FROM open_positions WHERE id = $1', rid) == 100
        assert await conn.fetchval('SELECT pending_cloid FROM close_jobs WHERE position_id = $1', rid) is None


async def test_an_entry_paths_sale_is_written_once_however_often_it_is_retried(pool):
    uid, [(sig, _)] = await seed(pool)
    async with pool.acquire() as conn:
        rid = await conn.fetchval(htl.SQL_PRE_ROW, uid, sig, 'ADA/USDT', 'ADA', 'BUY', 100.0, 5.0, 0.5, 0.55, 0.45)
        for sold in (Decimal('40'), Decimal('40'), Decimal('30')):
            await conn.execute(htl.SQL_ENTRY_SOLD, rid, sold)
        assert await conn.fetchval('SELECT close_fill_qty FROM open_positions WHERE id = $1', rid) == 40
        await conn.execute(htl.SQL_CLOSE_FILL, rid, Decimal('10'))
        row = await conn.fetchrow('SELECT close_fill_qty, close_job_fill_qty FROM open_positions WHERE id = $1', rid)
    assert tuple(row) == (50, 10)


async def test_the_other_slot_is_the_open_rows_of_the_other_kind(pool):
    uid, [(sig, _)] = await seed(pool)
    async with pool.acquire() as conn:
        rid = await conn.fetchval(htl.SQL_PRE_ROW, uid, sig, 'ADA/USDT', 'ADA', 'BUY', 1.0, 5.0, 0.5, 0.55, 0.45)
        assert await conn.fetch(htl.SQL_OTHER_SLOT, uid, 'hold') == []                  # not open yet
        await conn.fetchval(htl.SQL_PROMOTE, rid, '555', '8', '9', 1.0, 0.5, datetime.utcnow())
        assert [r['id'] for r in await conn.fetch(htl.SQL_OTHER_SLOT, uid, 'hold')] == [rid]
        assert await conn.fetch(htl.SQL_OTHER_SLOT, uid, 't1') == []


async def hold_offer(pool, n=0, mtid='a' * 32):
    """(user_id, signal_pk, delivery_id) of one live hold offer."""
    async with pool.acquire() as conn:
        uid = await conn.fetchval("INSERT INTO follower_users (api_key, email, agent_active, credentials_set, "
                                  "access_granted) VALUES ($1, $2, true, true, true) RETURNING id",
                                  'nk_h%d' % n, 'h%d@example.com' % n)
        sig = await conn.fetchval(
            "INSERT INTO signals (signal_id, action, symbol, entry_price, stop_loss, created_at, strategy, "
            "master_trade_id, hold_r_b, hold_n2, hold_leader_trade_id) VALUES ($1, 'BUY', 'BNB/USDT', 600, 540, "
            "NOW() - INTERVAL '5 days', 'hold', $2, 0.02, 1.0, $3) RETURNING id", 'hold-%d' % n, mtid, 'l%d' % n)
        d = await conn.fetchval(
            "INSERT INTO signal_deliveries (signal_id, user_id, acknowledged, delivered_at, offer_ms) VALUES "
            "($1, $2, false, NOW(), (EXTRACT(EPOCH FROM NOW()) * 1000)::bigint) RETURNING id", sig, uid)
    return uid, sig, d


@pytest.fixture
async def hold_pool(pool):
    async with pool.acquire() as conn:
        await conn.execute(str(CreateTable(fm.HoldSitout.__table__).compile(dialect=postgresql.dialect())))
    yield pool


async def test_a_hold_offer_is_polled_claimed_once_and_recorded(hold_pool):
    uid, sig, delivery = await hold_offer(hold_pool)
    async with hold_pool.acquire() as conn:
        [pending] = await conn.fetch(htl.SQL_PENDING_HOLDS)
        assert pending['delivery_id'] == delivery and pending['strategy'] == 'hold'
        assert await conn.fetchval(htl.SQL_ACK_HOLD, delivery) == delivery
        assert await conn.fetchval(htl.SQL_ACK_HOLD, delivery) is None
        rid = await conn.fetchval(htl.SQL_PRE_ROW_HOLD, uid, sig, 'BNB/USDT', 'BNB', 'BUY', 3.333, 6, 600.0, 540.0)
        row = await conn.fetchrow('SELECT kind, target_tp, status, entry_cloids FROM open_positions WHERE id = $1',
                                  rid)
        assert tuple(row) == ('hold', None, 'needs_recovery', True)
        assert await conn.fetchval(htl.SQL_HOLD_USED, sig) == pytest.approx(3.333)
        await conn.execute(htl.SQL_NOT_ENTERED, rid)
        assert await conn.fetchval(htl.SQL_HOLD_USED, sig) == 0


@pytest.mark.parametrize('case', ['sitout', 'closed', 'same_leader'])
async def test_a_hold_offer_that_must_not_be_taken(case, hold_pool):
    uid, sig, delivery = await hold_offer(hold_pool)
    async with hold_pool.acquire() as conn:
        if case == 'sitout':
            await conn.execute("INSERT INTO hold_sitouts (user_id, master_trade_id, reason) VALUES ($1, $2, "
                               "'STOPPED_OUT')", uid, 'a' * 32)
        elif case == 'closed':
            await conn.execute("INSERT INTO master_closes (master_trade_id, symbol, side, reason, master_closed_ms, "
                               "received_at) VALUES ($1, 'BNB/USDT', 'BUY', 'time_exit', 1, NOW())", 'a' * 32)
        else:
            rid = await conn.fetchval(htl.SQL_PRE_ROW_HOLD, uid, sig, 'BNB/USDT', 'BNB', 'BUY', 1.0, 6, 600.0,
                                      540.0)
            await conn.execute("UPDATE open_positions SET status = 'closed' WHERE id = $1", rid)
        assert await conn.fetch(htl.SQL_PENDING_HOLDS) == []
        assert await conn.fetchval(htl.SQL_ACK_HOLD, delivery) is None


async def test_the_hold_close_statements_rearm_and_report_late(hold_pool):
    uid, sig, _ = await hold_offer(hold_pool)
    async with hold_pool.acquire() as conn:
        rid = await conn.fetchval(htl.SQL_PRE_ROW_HOLD, uid, sig, 'BNB/USDT', 'BNB', 'BUY', 1.0, 6, 600.0, 540.0)
        assert (await conn.fetchrow(htl.SQL_CLOSE_ROW, rid))['kind'] == 'hold'
        await conn.execute("INSERT INTO master_closes (master_trade_id, symbol, side, reason, master_closed_ms, "
                           "received_at) VALUES ($1, 'BNB/USDT', 'BUY', 'leader_exit', 1, NOW() - INTERVAL "
                           "'2 hours')", 'a' * 32)
        await conn.execute("INSERT INTO close_jobs (position_id, user_id, master_trade_id, status, attempts, "
                           "created_at, updated_at) VALUES ($1, $2, $3, 'failed', 6, NOW(), NOW() - INTERVAL "
                           "'2 hours')", rid, uid, 'a' * 32)
        assert [r['id'] for r in await conn.fetch(htl.SQL_HOLD_CLOSE_LATE)] == [rid]
        await conn.execute("UPDATE close_jobs SET last_error = 'FAIL_SIDE_MISMATCH: x'")
        assert await conn.fetch(htl.SQL_CLOSE_REARM) == []
        await conn.execute('UPDATE close_jobs SET last_error = NULL')
        assert [r['position_id'] for r in await conn.fetch(htl.SQL_CLOSE_REARM)] == [rid]
        job = await conn.fetchrow('SELECT status, attempts, last_error FROM close_jobs')
    assert tuple(job) == ('pending', 0, 're-armed')


async def test_the_credentials_read_returns_the_stored_pair(pool):
    uid, _ = await seed(pool)
    async with pool.acquire() as conn:
        await conn.execute("UPDATE follower_users SET hl_private_key_encrypted = 'k', hl_wallet_address = 'w' "
                           "WHERE id = $1", uid)
        row = await conn.fetchrow(htl.SQL_CREDS, uid)
    assert (row['hl_private_key_encrypted'], row['hl_wallet_address']) == ('k', 'w')
