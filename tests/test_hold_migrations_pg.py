"""
The hold migration against a real Postgres 17: old tables with rows, the real runner, the raw v2 signal insert.
OUTSIDE the gate list; run once before a push:

    TEST_DATABASE_URL=postgresql://... pytest tests/test_hold_migrations_pg.py      # psycopg2-binary

Use a THROWAWAY database, never production. Each test works in its own schema and drops it afterwards.
"""
import os
import uuid

import pytest
from sqlalchemy.dialects import postgresql
from sqlalchemy.schema import CreateTable

from tests.fakes import fake_hl  # noqa: F401  (installs the SDK stubs)

import follower_models as fm
import hold_migrations as hm

URL = os.getenv('TEST_DATABASE_URL')
pytestmark = pytest.mark.skipif(not URL, reason='TEST_DATABASE_URL not set')

# the live tables as they are before this wave, cut to the columns the migration and these tests touch
OLD_TABLES = (
    "CREATE TABLE follower_users (id SERIAL PRIMARY KEY, api_key TEXT, email TEXT)",
    "CREATE TABLE signals (id SERIAL PRIMARY KEY, signal_id TEXT, take_profit DOUBLE PRECISION NOT NULL)",
    "CREATE TABLE signal_deliveries (id SERIAL PRIMARY KEY)",
    "CREATE TABLE open_positions (id SERIAL PRIMARY KEY, target_tp DOUBLE PRECISION NOT NULL)",
)


class Counting:
    """A real connection that records the DDL its cursors run."""

    def __init__(self, conn, ran):
        self._conn, self._ran = conn, ran

    def cursor(self):
        cur, ran = self._conn.cursor(), self._ran

        class Cursor:
            def execute(self, sql, params=None):
                if sql.startswith(('ALTER', 'CREATE')):
                    ran.append(sql)
                cur.execute(sql, params)

            def fetchone(self):
                return cur.fetchone()

            def close(self):
                cur.close()
        return Cursor()

    def close(self):
        self._conn.close()

    @property
    def autocommit(self):
        return self._conn.autocommit

    @autocommit.setter
    def autocommit(self, value):
        self._conn.autocommit = value


@pytest.fixture
def pg():
    """(connect(), cursor) inside a fresh schema."""
    import psycopg2
    schema = 'hlh_test_' + uuid.uuid4().hex[:12]
    admin = psycopg2.connect(URL)
    admin.autocommit = True
    cur = admin.cursor()
    cur.execute('CREATE SCHEMA %s' % schema)
    cur.execute('SET search_path TO %s' % schema)

    def connect():
        return psycopg2.connect(URL, options='-c search_path=%s' % schema)
    try:
        yield connect, cur
    finally:
        cur.execute('DROP SCHEMA %s CASCADE' % schema)
        admin.close()


def apply(connect):
    ran, alerts = [], []
    hm.apply(lambda: Counting(connect(), ran), lambda code, failed: alerts.append(failed), sleep=lambda s: None)
    assert alerts == []
    return ran


def test_old_tables_with_rows_are_migrated_once(pg):
    connect, cur = pg
    for ddl in OLD_TABLES:
        cur.execute(ddl)
    cur.execute("INSERT INTO follower_users (api_key, email) VALUES ('nk_t', 't@example.com')")
    cur.execute("INSERT INTO signals (signal_id, take_profit) VALUES ('s', 0.55)")
    cur.execute("INSERT INTO signal_deliveries DEFAULT VALUES")
    cur.execute("INSERT INTO open_positions (target_tp) VALUES (0.55)")
    assert len(apply(connect)) == len(hm.STATEMENTS)
    for sql, expected in (("SELECT strategy FROM signals", 't1'), ("SELECT kind FROM open_positions", 't1'),
                          ("SELECT hold_enabled FROM follower_users", True),
                          ("SELECT close_job_fill_qty FROM open_positions", None),
                          ("SELECT offer_ms FROM signal_deliveries", None)):
        cur.execute(sql)
        assert cur.fetchone()[0] == expected, sql
    cur.execute("INSERT INTO open_positions (target_tp) VALUES (NULL)")
    cur.execute("INSERT INTO signals (signal_id, take_profit) VALUES ('h', NULL)")
    cur.execute("INSERT INTO hold_offers (master_trade_id, offer_ms, offer_kind) VALUES ('a', 1, 'entry')")
    cur.execute("INSERT INTO hold_sitouts (user_id, master_trade_id, reason) VALUES (1, 'a', 'STOPPED_OUT')")
    assert apply(connect) == []


def test_a_fresh_create_all_database_needs_no_ddl_and_defaults_t1(pg):
    connect, cur = pg
    for table in fm.Base.metadata.sorted_tables:
        cur.execute(str(CreateTable(table).compile(dialect=postgresql.dialect())))
    assert apply(connect) == []
    cur.execute("INSERT INTO signals (signal_id, action, symbol, entry_price, stop_loss, take_profit) "
                "VALUES ('s', 'BUY', 'ADA/USDT', 0.5, 0.45, 0.55) RETURNING strategy")
    assert cur.fetchone()[0] == 't1'
