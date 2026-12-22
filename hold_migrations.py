"""
Boot-time schema for the BNB hold (strategy 'hold'). Additive and idempotent.

With the Railway healthcheck the old container keeps trading while this one boots, so nothing here may queue behind
its transactions: every statement is looked up in information_schema first and skipped when already applied
(ADD COLUMN IF NOT EXISTS, DROP NOT NULL and CREATE ... IF NOT EXISTS still request table locks), the rest run under
lock_timeout = 5s with 3 tries. A failed ESSENTIAL statement (anything the ORM or the ADA path reads) aborts the boot;
any other failure turns only the hold off.
"""
import asyncio
import os
import re
import threading
import time

STATEMENTS = (
    "ALTER TABLE signals ADD COLUMN IF NOT EXISTS strategy VARCHAR(8) DEFAULT 't1'",
    "ALTER TABLE signals ADD COLUMN IF NOT EXISTS hold_r_b DOUBLE PRECISION",
    "ALTER TABLE signals ADD COLUMN IF NOT EXISTS hold_n2 DOUBLE PRECISION",
    "ALTER TABLE signals ADD COLUMN IF NOT EXISTS hold_leader_trade_id VARCHAR(64)",
    "ALTER TABLE signals ADD COLUMN IF NOT EXISTS hold_leader_entry_ms BIGINT",
    "ALTER TABLE signals ALTER COLUMN take_profit DROP NOT NULL",
    "ALTER TABLE signal_deliveries ADD COLUMN IF NOT EXISTS offer_ms BIGINT",
    "ALTER TABLE open_positions ADD COLUMN IF NOT EXISTS kind VARCHAR(8) DEFAULT 't1'",
    "ALTER TABLE open_positions ADD COLUMN IF NOT EXISTS close_job_fill_qty NUMERIC",
    "ALTER TABLE open_positions ALTER COLUMN target_tp DROP NOT NULL",
    "ALTER TABLE follower_users ADD COLUMN IF NOT EXISTS hold_enabled BOOLEAN DEFAULT TRUE",
    "CREATE TABLE IF NOT EXISTS hold_offers ("
    " master_trade_id VARCHAR(32) NOT NULL, offer_ms BIGINT NOT NULL, offer_kind VARCHAR(8) NOT NULL,"
    " received_at TIMESTAMP NOT NULL DEFAULT NOW(), delivered INTEGER NOT NULL DEFAULT 0,"
    " PRIMARY KEY (master_trade_id, offer_ms))",
    "CREATE TABLE IF NOT EXISTS hold_sitouts ("
    " user_id INTEGER NOT NULL, master_trade_id VARCHAR(32) NOT NULL, reason VARCHAR(32) NOT NULL,"
    " created_at TIMESTAMP NOT NULL DEFAULT NOW(), PRIMARY KEY (user_id, master_trade_id))",
)

# Read by the ADA path too (ORM models, monitor and guardian SELECTs, the pending query)
ESSENTIAL = (
    "signals ADD COLUMN IF NOT EXISTS strategy",
    "signals ADD COLUMN IF NOT EXISTS hold_r_b",
    "signals ADD COLUMN IF NOT EXISTS hold_n2",
    "signals ADD COLUMN IF NOT EXISTS hold_leader_trade_id",
    "signals ADD COLUMN IF NOT EXISTS hold_leader_entry_ms",
    "signal_deliveries ADD COLUMN IF NOT EXISTS offer_ms",
    "open_positions ADD COLUMN IF NOT EXISTS kind",
    "open_positions ADD COLUMN IF NOT EXISTS close_job_fill_qty",
    "follower_users ADD COLUMN IF NOT EXISTS hold_enabled",
)


def already_applied(cur, stmt):
    """True when the statement is a no-op on this database. Any doubt is False: the statement then runs."""
    try:
        m = re.match(r"ALTER TABLE (\w+) ADD COLUMN IF NOT EXISTS (\w+)", stmt)
        if m:
            cur.execute("SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() "
                        "AND table_name = %s AND column_name = %s", (m.group(1), m.group(2)))
            return cur.fetchone() is not None
        m = re.match(r"ALTER TABLE (\w+) ALTER COLUMN (\w+) DROP NOT NULL", stmt)
        if m:
            cur.execute("SELECT is_nullable FROM information_schema.columns WHERE table_schema = current_schema() "
                        "AND table_name = %s AND column_name = %s", (m.group(1), m.group(2)))
            row = cur.fetchone()
            return row is not None and str(row[0]).upper() == 'YES'
        m = re.match(r"CREATE TABLE IF NOT EXISTS (\w+)", stmt)
        if m:
            cur.execute("SELECT 1 FROM information_schema.tables WHERE table_schema = current_schema() "
                        "AND table_name = %s", (m.group(1),))
            return cur.fetchone() is not None
    except Exception:
        return False
    return False


def run(connect, sleep=time.sleep):
    """Apply the statements on a fresh autocommit connection (7 connection tries).
    Returns (essential_failed, degraded) lists of 'statement: error'. No connection at all raises."""
    conn, err = None, None
    for attempt in range(1, 8):
        try:
            conn = connect()
            break
        except Exception as e:
            err = e
            if attempt < 7:
                sleep(min(2 ** attempt, 30))
    if conn is None:
        raise RuntimeError("no database connection: %s" % err) from err
    essential_failed, degraded = [], []
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("SET lock_timeout = '5s'")             # never queue behind (or block) the live trading tables
    for stmt in STATEMENTS:
        if already_applied(cur, stmt):
            continue
        last = None
        for attempt in range(3):                       # a lock timeout is transient
            try:
                cur.execute(stmt)
                last = None
                break
            except Exception as e:
                last = e
                if attempt < 2:
                    sleep(1 + attempt)
        if last is not None:
            print(f"⚠️ HOLD migration failed ({stmt[:60]}...): {last}")
            (essential_failed if any(k in stmt for k in ESSENTIAL) else degraded).append(f"{stmt[:70]}: {last}")
    try:
        cur.close()
        conn.close()
    except Exception as e:
        print(f"⚠️ HOLD migration: closing the connection failed: {e}")
    return essential_failed, degraded


def apply(connect, alert, sleep=time.sleep):
    """run(), then: an essential failure aborts the boot (SystemExit also passes any `except Exception` around the
    call); any other failure forces HOLD_ENABLED=0 and alerts, and the ADA path keeps running."""
    try:
        essential_failed, degraded = run(connect, sleep)
    except Exception as e:
        raise SystemExit(f"HOLD_MIGRATION_ESSENTIAL_FAILED: schema could not be applied ({e})")
    if essential_failed:
        raise SystemExit("HOLD_MIGRATION_ESSENTIAL_FAILED: " + '; '.join(essential_failed))
    if not degraded:
        print("✅ Hold schema up to date")
        return
    os.environ['HOLD_ENABLED'] = '0'
    print(f"🚨 HOLD_MIGRATION_INCOMPLETE: {len(degraded)} statement(s) failed - HOLD_ENABLED forced to 0")
    try:
        alert('HOLD_MIGRATION_INCOMPLETE', degraded)
    except Exception as e:
        print(f"⚠️ Could not alert HOLD_MIGRATION_INCOMPLETE: {e}")


def make_alert(connect):
    """alert(code, failed): an error_logs row and an admin notice from a daemon thread, never on the import path (no
    event loop is running there). Returns the thread."""
    def alert(code, failed):
        def _send():
            try:
                conn = connect()
                conn.autocommit = True
                cur = conn.cursor()
                cur.execute("INSERT INTO error_logs (api_key, error_type, error_message, context) "
                            "VALUES (%s, %s, %s, %s)", ('system', code, '; '.join(failed)[:500], None))
                cur.close()
                conn.close()
            except Exception as e:
                print(f"⚠️ Could not write the {code} error_logs row: {e}")
            try:
                from order_utils import notify_admin
                asyncio.run(notify_admin(title=f"{code} (Hyperliquid follower)",
                                         details={"Failed": '; '.join(failed)[:800],
                                                  "Action": "HOLD_ENABLED forced to 0 until a redeploy"},
                                         level="error"))
            except Exception as e:
                print(f"⚠️ Could not notify admin about {code}: {e}")

        thread = threading.Thread(target=_send, name='migration-alert', daemon=True)
        thread.start()
        return thread
    return alert
