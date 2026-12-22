"""
Wave 3 T0: the BNB hold schema migration (hold_migrations.py), the model defaults, config.hold_switch(), the boot
wiring, and the fake SQL handlers later tasks code against (fed the plan's section 2.5 text).
"""
import ast
import json
import os
import re
import threading
from datetime import timedelta, timezone
from decimal import Decimal

import pytest

from tests.fakes import fake_hl  # noqa: F401  (SDK stubs before any app module)

import config
import follower_models as fm
import hold_migrations as hm
from tests.fakes import fake_hold
from tests.fakes.fake_hl import FakeVenue

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

COLUMNS = (('signals', 'strategy'), ('signals', 'hold_r_b'), ('signals', 'hold_n2'),
           ('signals', 'hold_leader_trade_id'), ('signals', 'hold_leader_entry_ms'), ('signal_deliveries', 'offer_ms'),
           ('open_positions', 'kind'), ('open_positions', 'close_job_fill_qty'), ('follower_users', 'hold_enabled'))
NULLABLE = (('signals', 'take_profit'), ('open_positions', 'target_tp'))
TABLES = ('hold_offers', 'hold_sitouts')
N_STATEMENTS = len(COLUMNS) + len(NULLABLE) + len(TABLES)


class Catalogue:
    """A psycopg2-like connection over a catalogue of columns (name -> nullable) and tables."""

    def __init__(self, migrated=False, fail=None, times=None, broken_checks=False):
        self.columns = {c: 'NO' for c in NULLABLE}
        self.tables = set()
        if migrated:
            self.columns = {c: 'YES' for c in COLUMNS + NULLABLE}
            self.tables = set(TABLES)
        self.fail, self.times, self.broken_checks = fail, times, broken_checks
        self.ddl, self.ran, self.autocommit, self._row = [], [], False, None

    def __call__(self):
        return self

    def cursor(self):
        return self

    def close(self):
        pass

    def execute(self, sql, params=None):
        self.ran.append(sql)
        if sql.startswith('SELECT'):
            if self.broken_checks:
                raise RuntimeError('catalogue unreadable')
            if 'is_nullable' in sql:
                v = self.columns.get(params)
                self._row = None if v is None else (v,)
            elif 'information_schema.columns' in sql:
                self._row = (1,) if params in self.columns else None
            else:
                self._row = (1,) if params[0] in self.tables else None
            return
        if sql.startswith('SET'):
            return
        self.ddl.append(sql)
        if self.fail and self.fail in sql and (self.times is None or self.times > 0):
            if self.times is not None:
                self.times -= 1
            raise RuntimeError('canceling statement due to lock timeout')
        m = (re.match(r'ALTER TABLE (\w+) ADD COLUMN IF NOT EXISTS (\w+)', sql)
             or re.match(r'ALTER TABLE (\w+) ALTER COLUMN (\w+) DROP NOT NULL', sql))
        if m:
            self.columns[m.groups()] = 'YES'
        m = re.match(r'CREATE TABLE IF NOT EXISTS (\w+)', sql)
        if m:
            self.tables.add(m.group(1))

    def fetchone(self):
        return self._row


class Alerts(list):
    def __call__(self, code, failed):
        self.append((code, failed))


@pytest.fixture(autouse=True)
def _hold_env(monkeypatch):
    monkeypatch.setenv('HOLD_ENABLED', '1')
    monkeypatch.delenv('GUARDIAN_MODE', raising=False)


def apply(cat, slept=None):
    alerts = Alerts()
    hm.apply(cat, alerts, sleep=(slept.append if slept is not None else lambda s: None))
    return alerts


# ---------------------------------------------------------------- the runner
def test_an_old_database_runs_every_statement():
    cat = Catalogue()
    assert apply(cat) == [] and len(cat.ddl) == N_STATEMENTS
    assert cat.autocommit is True and cat.ran[0] == "SET lock_timeout = '5s'"
    assert set(COLUMNS) <= set(cat.columns) and cat.tables == set(TABLES)
    assert os.environ['HOLD_ENABLED'] == '1'


def test_a_migrated_database_runs_no_ddl():
    cat = Catalogue(migrated=True)
    assert apply(cat) == [] and cat.ddl == []


@pytest.mark.parametrize('item', COLUMNS + NULLABLE + TABLES)
def test_only_the_missing_piece_runs(item):
    cat = Catalogue(migrated=True)
    if item in TABLES:
        cat.tables.discard(item)
    elif item in NULLABLE:
        cat.columns[item] = 'NO'
    else:
        del cat.columns[item]
    apply(cat)
    [ddl] = cat.ddl
    assert all(part in ddl for part in ([item] if item in TABLES else item))


@pytest.mark.parametrize('table,column', COLUMNS)
def test_each_essential_failure_aborts_the_boot(table, column):
    cat = Catalogue(fail='%s ADD COLUMN IF NOT EXISTS %s ' % (table, column))
    with pytest.raises(SystemExit, match='HOLD_MIGRATION_ESSENTIAL_FAILED'):
        apply(cat)
    assert len([s for s in cat.ddl if cat.fail in s]) == 3


def test_there_are_nine_essential_statements():
    assert len(hm.ESSENTIAL) == 9
    assert all(sum(k in s for s in hm.STATEMENTS) == 1 for k in hm.ESSENTIAL)


def test_a_lock_timeout_is_retried():
    cat, slept = Catalogue(fail='signals ADD COLUMN IF NOT EXISTS strategy', times=2), []
    assert apply(cat, slept=slept) == [] and ('signals', 'strategy') in cat.columns
    assert slept == [1, 2]


@pytest.mark.parametrize('fail', ['take_profit DROP NOT NULL', 'target_tp DROP NOT NULL', 'hold_offers',
                                  'hold_sitouts'])
def test_a_non_essential_failure_turns_only_the_hold_off(fail):
    [(code, failed)] = apply(Catalogue(fail=fail))
    assert code == 'HOLD_MIGRATION_INCOMPLETE' and len(failed) == 1 and fail in failed[0]
    assert os.environ['HOLD_ENABLED'] == '0' and config.hold_switch()['effective'] is False


def test_a_failing_alert_does_not_abort_a_degraded_boot():
    def alert(code, failed):
        raise RuntimeError('alert down')
    hm.apply(Catalogue(fail='hold_offers'), alert, sleep=lambda s: None)
    assert os.environ['HOLD_ENABLED'] == '0'


def test_no_connection_aborts_after_seven_tries():
    tries, slept = [], []

    def connect():
        tries.append(1)
        raise OSError('refused')
    with pytest.raises(SystemExit, match='HOLD_MIGRATION_ESSENTIAL_FAILED'):
        hm.apply(connect, Alerts(), sleep=slept.append)
    assert len(tries) == 7 and len(slept) == 6


def test_a_broken_catalogue_check_runs_the_statement():
    cat = Catalogue(migrated=True, broken_checks=True)
    apply(cat)
    assert len(cat.ddl) == N_STATEMENTS
    assert not any(hm.already_applied(cat, s) for s in hm.STATEMENTS)


def test_the_alert_writes_error_logs_and_notifies_from_a_daemon_thread(monkeypatch):
    import order_utils
    sent, wrote = [], []

    async def notify(title, details, level='warning'):
        sent.append((title, level, details))
        return True
    monkeypatch.setattr(order_utils, 'notify_admin', notify)

    class Conn(Catalogue):
        def execute(self, sql, params=None):
            wrote.append((sql, params, threading.current_thread()))
    thread = hm.make_alert(Conn())('HOLD_MIGRATION_INCOMPLETE', ['x: lock timeout'])
    thread.join(10)
    [(sql, params, on)] = wrote
    assert 'INSERT INTO error_logs' in sql and params[1] == 'HOLD_MIGRATION_INCOMPLETE'
    assert on is thread and thread.daemon and sent[0][1] == 'error'


# ---------------------------------------------------------------- boot wiring
def _main_tree():
    with open(os.path.join(ROOT, 'main.py'), encoding='utf-8') as f:
        return ast.parse(f.read())


def test_the_migration_call_sits_outside_the_big_try_before_the_routers():
    tree = _main_tree()
    parents = {c: p for p in ast.walk(tree) for c in ast.iter_child_nodes(p)}
    [call] = [n for n in ast.walk(tree) if isinstance(n, ast.Call) and ast.unparse(n.func) == 'hold_migrations.apply']
    node, chain = call, []
    while node in parents:
        node = parents[node]
        chain.append(node)
    assert not any(isinstance(n, ast.Try) for n in chain)
    assert any(isinstance(n, ast.If) and ast.unparse(n.test) == 'DATABASE_URL' for n in chain)
    router = next(n for n in ast.walk(tree) if isinstance(n, ast.Call) and ast.unparse(n.func) == 'app.include_router')
    assert call.lineno < router.lineno


def test_railway_waits_for_the_healthcheck():
    with open(os.path.join(ROOT, 'railway.json'), encoding='utf-8') as f:
        deploy = json.load(f)['deploy']
    assert deploy['healthcheckPath'] == '/health' and deploy['healthcheckTimeout'] == 600


# ---------------------------------------------------------------- models
def test_a_raw_insert_on_a_fresh_database_gets_the_server_defaults():
    from sqlalchemy import create_engine, text

    import follower_endpoints as fe
    engine = create_engine('sqlite://')
    fm.Base.metadata.create_all(engine)
    with engine.begin() as c:
        c.execute(text(fe.SQL_SIGNAL_V2_INSERT), dict.fromkeys(
            ('signal_id', 'action', 'symbol', 'entry_price', 'stop_loss', 'take_profit', 'leverage', 'risk_pct',
             'timeframe', 'trend_strength', 'volatility', 'notes', 'created_at', 'master_trade_id'), 1))
        assert c.execute(text('SELECT strategy FROM signals')).scalar() == 't1'
        c.execute(text("INSERT INTO follower_users (api_key, email) VALUES ('k', 'e')"))
        assert c.execute(text('SELECT hold_enabled FROM follower_users')).scalar() in (1, True)
        c.execute(text("INSERT INTO open_positions (user_id, entry_order_id, symbol, side, quantity, target_tp, "
                       "target_sl) VALUES (1, 'E', 'BNB/USDT', 'BUY', 1, NULL, 500)"))
        assert c.execute(text('SELECT kind, close_job_fill_qty FROM open_positions')).one() == ('t1', None)
        c.execute(text("INSERT INTO hold_offers (master_trade_id, offer_ms, offer_kind) VALUES ('a', 1, 'entry')"))
        assert c.execute(text('SELECT delivered FROM hold_offers')).scalar() == 0
        assert c.execute(text('SELECT received_at FROM hold_offers')).scalar() is not None
        c.execute(text("INSERT INTO hold_sitouts (user_id, master_trade_id, reason) VALUES (1, 'a', 'STOPPED_OUT')"))
        assert c.execute(text('SELECT created_at FROM hold_sitouts')).scalar() is not None


def test_model_columns_and_nullability():
    for table, column in COLUMNS:
        assert column in fm.Base.metadata.tables[table].c
    for table, column in NULLABLE:
        assert fm.Base.metadata.tables[table].c[column].nullable
    assert {'HoldOffer', 'HoldSitout'} <= set(fm.__all__)


# ---------------------------------------------------------------- config.hold_switch
@pytest.mark.parametrize('enabled,mode,requested,enforce', [
    (None, None, False, False), ('', 'enforce', False, True), ('junk', 'enforce', False, True),
    ('1', None, True, False), ('true', 'shadow', True, False), ('yes', 'junk', True, False),
    ('on', ' Enforce ', True, True), (' TRUE ', 'enforce', True, True), ('0', 'enforce', False, True)])
def test_hold_switch(monkeypatch, enabled, mode, requested, enforce):
    for name, value in (('HOLD_ENABLED', enabled), ('GUARDIAN_MODE', mode)):
        if value is None:
            monkeypatch.delenv(name, raising=False)
        else:
            monkeypatch.setenv(name, value)
    assert config.hold_switch() == {'requested': requested, 'enforce': enforce,
                                    'effective': requested and enforce}


def test_hold_switch_reads_every_call_and_fails_off(monkeypatch):
    monkeypatch.setenv('GUARDIAN_MODE', 'enforce')
    assert config.hold_switch()['effective'] is True
    import follower_guard
    monkeypatch.setattr(follower_guard, 'guardian_mode', lambda *a: 1 / 0)
    assert config.hold_switch() == {'requested': True, 'enforce': False, 'effective': False}


# ---------------------------------------------------------------- the fake handlers, fed the plan's SQL text
LIVE = """
   s.strategy = 'hold' AND sd.acknowledged = false AND COALESCE(sd.failed, false) = false
   AND sd.delivered_at > NOW() - INTERVAL '15 minutes'
   AND sd.offer_ms BETWEEN EXTRACT(EPOCH FROM NOW()) * 1000 - 900000 AND EXTRACT(EPOCH FROM NOW()) * 1000 + 300000
   AND NOT EXISTS (SELECT 1 FROM master_closes mc WHERE mc.master_trade_id = s.master_trade_id)
   AND NOT EXISTS (SELECT 1 FROM hold_sitouts h WHERE h.user_id = sd.user_id AND h.master_trade_id = s.master_trade_id)
   AND NOT EXISTS (SELECT 1 FROM open_positions op JOIN signals x ON x.id = op.signal_id WHERE op.user_id = sd.user_id
       AND x.hold_leader_trade_id = s.hold_leader_trade_id AND op.entry_order_id <> 'not-entered')
"""
PENDING = ("/* hle:pending_holds */ SELECT u.id AS user_id, s.stop_loss, sd.offer_ms, s.strategy, "
           "s.master_trade_id, s.hold_r_b, s.hold_n2, sd.delivered_at AS signal_created_at, (SELECT op.id FROM "
           "open_positions op WHERE op.user_id = u.id AND op.status = 'needs_recovery' ORDER BY op.id DESC LIMIT 1) "
           "as waiting_row_id FROM follower_users u JOIN signal_deliveries sd ON "
           "sd.user_id = u.id JOIN signals s ON sd.signal_id = s.id WHERE u.agent_active = true AND "
           "u.credentials_set = true AND u.access_granted = true AND (u.pending_invoice_id IS NULL OR "
           "u.invoice_due_date IS NULL OR u.invoice_due_date > CURRENT_TIMESTAMP) AND "
           "COALESCE(u.hold_enabled, true) = true AND " + LIVE + " ORDER BY sd.delivered_at")
ACK = ("/* hle:ack_hold */ UPDATE signal_deliveries sd SET acknowledged = true, acknowledged_at = NOW(), executed = "
       "true, executed_at = NOW() FROM signals s WHERE sd.id = $1 AND s.id = sd.signal_id AND " + LIVE +
       " AND NOT EXISTS (SELECT 1 FROM open_positions r WHERE r.user_id = sd.user_id AND r.status = "
       "'needs_recovery') RETURNING sd.id")
REARM = ("/* t1c:rearm */ UPDATE close_jobs cj SET status = 'pending', attempts = 0, created_at = NOW(), updated_at "
         "= NOW(), last_error = 're-armed' FROM open_positions op, master_closes mc WHERE op.id = cj.position_id AND "
         "mc.master_trade_id = cj.master_trade_id AND op.kind = 'hold' AND op.status IN ('open', 'needs_recovery') "
         "AND cj.status IN ('failed', 'expired', 'done') AND cj.updated_at < NOW() - INTERVAL '1 hour' AND "
         "COALESCE(cj.last_error, '') NOT LIKE 'FAIL_S%_MISMATCH%' RETURNING cj.position_id")
MTID = 'ab' * 16


def db_ms(db):
    return int(db.now().replace(tzinfo=timezone.utc).timestamp() * 1000)


@pytest.fixture
def hold():
    db = fake_hold.HoldDB()
    db.add_user(1)
    return db, fake_hold.offer(db, 1, MTID, db_ms(db), 600.0, 570.0, 0.02, 0.5)


def live(db, d):
    """(listed by the poll, claimable); the claim is undone."""
    listed = [r['delivery_id'] for r in db.run('fetch', PENDING, ())] == [d['id']]
    saved = dict(d)
    claimed = db.run('fetchval', ACK, (d['id'],)) == d['id']
    d.clear()
    d.update(saved)
    return listed, claimed


def test_fake_offer_and_reoffer(hold):
    db, d = hold
    assert live(db, d) == (True, True)
    [row] = db.run('fetch', PENDING, ())
    assert (row['strategy'], row['offer_ms'], row['master_trade_id'], row['hold_r_b'], row['hold_n2'],
            row['stop_loss'], row['take_profit'], row['symbol']) == (
        'hold', d['offer_ms'], MTID, 0.02, 0.5, 570.0, None, 'BNB/USDT')
    assert row['signal_created_at'] == d['delivered_at'] and row['waiting_row_id'] is None
    again = fake_hold.offer(db, 1, MTID, db_ms(db) + 1, 600.0, 570.0, 0.02, 0.5)
    assert again['signal_id'] == d['signal_id'] and len(db.signals) == 1 and len(db.offers) == 2


def _position(db, d, **kw):
    return db.add_position(symbol='BNB/USDT', hl_coin='BNB', signal_id=d['signal_id'], kind='hold', target_tp=None,
                           **kw)


@pytest.mark.parametrize('why', ['acknowledged', 'failed', 'old_delivery', 'old_offer', 'future_offer', 'no_offer_ms',
                                 'master_closed', 'sit_out', 'same_leader_ended', 'not_hold'])
def test_fake_offer_live_refuses(hold, why):
    db, d = hold
    sg = db.signals[d['signal_id']]
    if why == 'acknowledged':
        d['acknowledged'] = True
    elif why == 'failed':
        d['failed'] = True
    elif why == 'old_delivery':
        d['delivered_at'] = db.now() - timedelta(minutes=16)
    elif why == 'old_offer':
        d['offer_ms'] = db_ms(db) - 901000
    elif why == 'future_offer':
        d['offer_ms'] = db_ms(db) + 302000
    elif why == 'no_offer_ms':
        d['offer_ms'] = None
    elif why == 'master_closed':
        db.add_master_close(MTID, symbol='BNB/USDT', reason='leader_exit')
    elif why == 'sit_out':
        db.sitouts[(1, MTID)] = 'STOPPED_OUT'
    elif why == 'same_leader_ended':
        other = db.add_signal('other', strategy='hold')
        other['hold_leader_trade_id'] = sg['hold_leader_trade_id']
        _position(db, {'signal_id': other['id']}, status='closed')
    else:
        sg['strategy'] = 't1'
    assert live(db, d) == (False, False)


def test_fake_a_not_entered_row_does_not_block_and_a_waiting_row_blocks_only_the_claim(hold):
    db, d = hold
    _position(db, d, status='closed_manual', entry_order_id='not-entered')
    assert live(db, d) == (True, True)
    db.add_position(status='needs_recovery')
    assert live(db, d) == (True, False)


@pytest.mark.parametrize('field,value', [('agent_active', False), ('hold_enabled', False), ('access_granted', False),
                                         ('credentials_set', False)])
def test_fake_pending_holds_user_filters(hold, field, value):
    db, _ = hold
    db.users[1][field] = value
    assert db.run('fetch', PENDING, ()) == []


def test_fake_ada_poll_filters_strategy_only_when_the_sql_does(hold):
    db, _ = hold
    sql = ("SELECT u.id FROM follower_users u JOIN signal_deliveries sd ON sd.user_id = u.id JOIN signals s ON "
           "sd.signal_id = s.id WHERE sd.acknowledged = false AND s.created_at > NOW() - INTERVAL '15 minutes'")
    assert len(db.run('fetch', sql, ())) == 1
    assert db.run('fetch', sql + " AND COALESCE(s.strategy, 't1') = 't1'", ()) == []


def test_fake_a_dropped_condition_is_not_enforced(hold):
    db, _ = hold
    db.sitouts[(1, MTID)] = 'STOPPED_OUT'
    cut = re.sub(r'AND NOT EXISTS \(SELECT 1 FROM hold_sitouts[^)]*\)', '', ' '.join(PENDING.split()))
    assert len(db.run('fetch', cut, ())) == 1


def test_fake_sales_job_fill_and_rows(hold):
    db, d = hold
    r = _position(db, d, quantity=10.0)
    assert (r['close_job_fill_qty'], db.add_position()['kind']) == (None, 't1')
    sold = ("/* hle:entry_sold */ UPDATE open_positions SET close_fill_qty = GREATEST(COALESCE(close_fill_qty, 0), $2) "
            "WHERE id = $1")
    db.run('execute', sold, (r['id'], Decimal('2')))
    db.run('execute', sold, (r['id'], Decimal('2')))
    assert r['close_fill_qty'] == 2
    old = "/* t1c:fill */ UPDATE open_positions SET close_fill_qty = COALESCE(close_fill_qty, 0) + $2 WHERE id = $1"
    db.run('execute', old, (r['id'], 1.0))
    assert r['close_fill_qty'] == 3 and r['close_job_fill_qty'] is None
    db.run('execute', old.replace(' WHERE', ', close_job_fill_qty = COALESCE(close_job_fill_qty, 0) + $2 WHERE'),
           (r['id'], Decimal('1.5')))
    assert r['close_fill_qty'] == Decimal('4.5') and r['close_job_fill_qty'] == Decimal('1.5')
    row_sql = "/* t1c:row */ SELECT id, COALESCE(kind, 't1') AS kind FROM open_positions WHERE id = $1"
    assert db.run('fetch', row_sql, (r['id'],))[0]['kind'] == 'hold'
    assert 'kind' not in db.run('fetch', "/* t1c:row */ SELECT id FROM open_positions WHERE id = $1", (r['id'],))[0]
    label = "/* t1c:exit_hint */ SELECT op.exit_hint, op.close_fill_qty%s FROM open_positions op WHERE op.id = $1"
    assert 'close_job_fill_qty' not in db.run('fetch', label % '', (r['id'],))[0]
    assert db.run('fetch', label % ', op.close_job_fill_qty', (r['id'],))[0]['close_job_fill_qty'] == Decimal('1.5')


def test_fake_other_slot_and_hold_used(hold):
    db, d = hold
    r = _position(db, d, quantity=3.0, status='open')
    _position(db, d, quantity=5.0, status='closed_manual', entry_order_id='not-entered')
    _position(db, d, quantity=7.0, status='closed', opened_at=db.now() - timedelta(hours=25))
    slot = ("/* hle:other_slot */ SELECT id, hl_coin, symbol, side, quantity, close_fill_qty, target_sl, tp_order_id, "
            "sl_order_id FROM open_positions WHERE user_id = $1 AND status = 'open' AND COALESCE(kind, 't1') <> $2")
    assert [x['id'] for x in db.run('fetch', slot, (1, 't1'))] == [r['id']]
    assert db.run('fetch', slot, (1, 'hold')) == []
    used = ("/* hle:hold_used */ SELECT COALESCE(SUM(quantity), 0) FROM open_positions WHERE signal_id = $1 AND kind "
            "= 'hold' AND entry_order_id <> 'not-entered' AND opened_at > NOW() - INTERVAL '24 hours'")
    assert db.run('fetchval', used, (d['signal_id'],)) == 3.0


def test_fake_pre_row_hold(hold):
    db, d = hold
    sql = ("/* hle:pre_row_hold */ INSERT INTO open_positions (user_id, signal_id, entry_order_id, symbol, hl_coin, "
           "side, quantity, leverage, entry_fill_price, target_tp, target_sl, opened_at, status, entry_cloids, kind) "
           "VALUES ($1, $2, 'pending-entry', $3, $4, $5, $6, $7, $8, NULL, $9, NOW() - INTERVAL '1 second', "
           "'needs_recovery', true, 'hold') RETURNING id")
    rid = db.run('fetchval', sql, (1, d['signal_id'], 'BNB/USDT', 'BNB', 'BUY', 2.0, 6.0, 600.0, 570.0))
    r = db.positions[rid]
    assert (r['kind'], r['target_tp'], r['target_sl'], r['status'], r['entry_order_id'], r['entry_cloids']) == (
        'hold', None, 570.0, 'needs_recovery', 'pending-entry', True)
    assert r['opened_at'] < db.now() and r['close_job_fill_qty'] is None


@pytest.mark.parametrize('status,error,age_h,kind,rearmed', [
    ('failed', 'boom', 2, 'hold', True), ('expired', None, 2, 'hold', True), ('done', None, 2, 'hold', True),
    ('failed', 'boom', 0, 'hold', False), ('failed', 'boom', 2, 't1', False), ('skipped', None, 2, 'hold', False),
    ('failed', 'FAIL_SIDE_MISMATCH: x', 2, 'hold', False), ('failed', 'FAIL_SYMBOL_MISMATCH: x', 2, 'hold', False)])
def test_fake_rearm(hold, status, error, age_h, kind, rearmed):
    db, d = hold
    r = _position(db, d, status='open')
    r['kind'] = kind
    db.add_master_close(MTID, symbol='BNB/USDT')
    job = db.add_job(r['id'], 1, MTID, status=status, attempts=4, created_at=db.now() - timedelta(hours=age_h))
    job['last_error'] = error
    got = db.run('fetch', REARM, ())
    assert got == ([{'position_id': r['id']}] if rearmed else [])
    assert (job['status'] == 'pending' and job['attempts'] == 0 and job['last_error'] == 're-armed') is rearmed


def test_fake_hold_rows_late_close_busy_and_sitout(hold):
    db, d = hold
    r = _position(db, d, status='open')
    ada = db.add_position(status='open')
    rows = db.run('fetch', "/* hlg:hold_rows */ SELECT op.id, op.user_id, op.symbol, op.hl_coin, u.api_key, u.email "
                  "FROM open_positions op JOIN follower_users u ON u.id = op.user_id WHERE op.status IN ('open', "
                  "'needs_recovery') AND op.kind = 'hold'", ())
    assert [x['id'] for x in rows] == [r['id']]
    late = ("/* t1c:hold_late */ SELECT op.id, op.user_id, mc.master_trade_id, u.api_key, u.email FROM open_positions "
            "op JOIN signals s ON s.id = op.signal_id JOIN master_closes mc ON mc.master_trade_id = s.master_trade_id "
            "JOIN follower_users u ON u.id = op.user_id WHERE op.kind = 'hold' AND op.status IN ('open', "
            "'needs_recovery') AND mc.received_at < NOW() - INTERVAL '1 hour'")
    mc = db.add_master_close(MTID, symbol='BNB/USDT')
    assert db.run('fetch', late, ()) == []
    mc['received_at'] = db.now() - timedelta(hours=2)
    assert [(x['id'], x['master_trade_id']) for x in db.run('fetch', late, ())] == [(r['id'], MTID)]
    job = db.add_job(ada['id'], 1, MTID, status='pending')
    job['pending_cloid'] = '0x1'
    busy = ("/* hlg:close_busy */ SELECT EXISTS (SELECT 1 FROM close_jobs cj WHERE cj.user_id = $1 AND cj.updated_at "
            "> NOW() - INTERVAL '180 seconds'%s)")
    by_coin = busy % " AND ($2::varchar IS NULL OR o.coin = $2)"
    assert db.run('fetchval', busy % '', (1, 'BNB')) is True
    assert db.run('fetchval', by_coin, (1, 'BNB')) is False
    assert db.run('fetchval', by_coin, (1, 'ADA')) is True and db.run('fetchval', by_coin, (1, None)) is True
    sitout = ("/* mon:sitout */ INSERT INTO hold_sitouts (user_id, master_trade_id, reason) SELECT $1::integer, "
              "s.master_trade_id, $3::varchar FROM signals s WHERE s.id = $2::integer AND s.master_trade_id IS NOT "
              "NULL ON CONFLICT (user_id, master_trade_id) DO NOTHING")
    db.run('execute', sitout, (1, d['signal_id'], 'STOPPED_OUT'))
    db.run('execute', sitout, (1, d['signal_id'], 'NEEDS_REVIEW'))
    assert db.sitouts == {(1, MTID): 'STOPPED_OUT'}


def test_fake_bnb_venue_and_fire_stop():
    venue = FakeVenue()
    fake_hold.add_bnb(venue, 600.0)
    asset = venue.meta['universe'][-1]
    assert (asset['name'], asset['szDecimals'], asset['maxLeverage']) == ('BNB', 3, 10)
    tables = dict(venue.meta['marginTables'])
    assert [(t['lowerBound'], t['maxLeverage']) for t in tables[asset['marginTableId']]['marginTiers']] == [
        ('0.0', 10), ('3000000.0', 5)]
    _, ctxs = venue._default_meta_and_asset_ctxs()
    assert float(ctxs[-1]['markPx']) == 600.0 and float(ctxs[-1]['dayNtlVlm']) > 0
    venue.set_position('0xa', 'BNB', 5.0, 600.0)
    oid = venue.add_order('0xa', 'BNB', 'A', 3.0, 570.0)
    fake_hold.fire_stop(venue, '0xa', oid, 569.0)
    assert venue.szi('0xa', 'BNB') == 2.0 and venue.orders('0xa') == []
    fill = venue.acct('0xa')['fills'][-1]
    assert (fill['oid'], fill['sz'], fill['px'], fill['side'], fill['dir']) == (oid, '3.0', '569.0', 'A', 'Close Long')
    assert venue.oid_orders[oid]['status'] == 'filled'
