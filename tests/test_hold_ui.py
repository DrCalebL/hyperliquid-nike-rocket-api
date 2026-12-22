"""
T12 screens of the BNB hold. The gate venv has neither psycopg2 nor asyncpg, so the real SQL of admin_dashboard.py
and main.py runs on sqlite behind two small stand-ins, and main.py's functions are loaded by ast (the file is not
importable offline). The dashboard is rendered like test_master_close does and its JavaScript is run in node.
"""
import ast
import asyncio
import importlib.util
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import traceback
import types
from datetime import datetime

import pytest

import follower_models

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WARNING = ('Your BNB hold is open. Its size does not change when you move money. If you withdraw now, the full '
           'position stays open, so if the stop is hit it costs a larger share of what is left in your account. '
           'Money you deposit now is used from the next BNB hold on.')

sqlite3.register_converter('TS', lambda b: datetime.fromisoformat(b.decode()))


def _read(name):
    with open(os.path.join(ROOT, name), encoding='utf-8') as f:
        return f.read()


# ---------------------------------------------------------------- database stand-in
def _make_db(path):
    """The model's columns only, so SQL naming a column that no model has fails here."""
    conn = sqlite3.connect(path)
    for model in (follower_models.User, follower_models.Signal, follower_models.OpenPosition,
                  follower_models.HoldSitout):
        table = model.__table__
        cols = ['%s %s' % (c.name, 'TS' if c.name.endswith('_at') else
                           'INTEGER' if c.name == 'id' else '') for c in table.columns]
        if table.name == 'hold_sitouts':
            cols = ['user_id INTEGER', 'master_trade_id', 'reason', "created_at DEFAULT '2026-12-23'",
                    'PRIMARY KEY (user_id, master_trade_id)']
        conn.execute('CREATE TABLE %s (%s)' % (table.name, ', '.join(cols)))
    conn.commit()
    conn.close()
    return path


def _open(path):
    conn = sqlite3.connect(path, detect_types=sqlite3.PARSE_DECLTYPES)
    conn.row_factory = sqlite3.Row
    return conn


def _insert(path, table, **row):
    conn = _open(path)
    conn.execute('INSERT INTO %s (%s) VALUES (%s)' % (table, ', '.join(row), ', '.join('?' * len(row))),
                 list(row.values()))
    conn.commit()
    conn.close()


def _rows(path, sql):
    conn = _open(path)
    out = [tuple(r) for r in conn.execute(sql)]
    conn.close()
    return out


def _position(path, pid, **over):
    row = dict(id=pid, user_id=1, signal_id=1, entry_order_id=str(pid), symbol='ADA/USDT', hl_coin='ADA',
               side='BUY', quantity=100.0, leverage=3.0, entry_fill_price=0.5, target_tp=0.6, target_sl=0.4,
               opened_at='2026-12-20 01:00:00', status='open', kind='t1')
    row.update(over)
    _insert(path, 'open_positions', **row)


def _hold(path, pid, **over):
    row = dict(symbol='BNB/USDT', hl_coin='BNB', quantity=2.0, entry_fill_price=600.0, target_tp=None,
               target_sl=500.0, kind='hold', signal_id=2)
    row.update(over)
    _position(path, pid, **row)


@pytest.fixture
def db(tmp_path):
    path = _make_db(str(tmp_path / 'ui.db'))
    _insert(path, 'follower_users', id=1, api_key='nk_' + 'a' * 30, email='one@example.test')
    _insert(path, 'signals', id=1, master_trade_id='ada-1')
    _insert(path, 'signals', id=2, master_trade_id='bnb-1')
    return path


class _PgCursor:
    def __init__(self, conn):
        self.cur = conn.cursor()

    def execute(self, sql, args=()):
        self.cur.execute(sql.replace('::text', '').replace('%s', '?'), args)

    def fetchall(self):
        return [tuple(r) for r in self.cur.fetchall()]

    @property
    def rowcount(self):
        return self.cur.rowcount

    def close(self):
        self.cur.close()


class _PgConn:
    def __init__(self, path):
        self.conn = _open(path)

    def cursor(self):
        return _PgCursor(self.conn)

    def commit(self):
        self.conn.commit()

    def rollback(self):
        self.conn.rollback()

    def close(self):
        self.conn.close()                                   # sqlite, like Postgres, drops the uncommitted work


def _fake_psycopg2(path):
    return types.SimpleNamespace(connect=lambda *a, **k: _PgConn(path))


@pytest.fixture
def admin(db, monkeypatch):
    monkeypatch.setitem(sys.modules, 'psycopg2', _fake_psycopg2(db))
    spec = importlib.util.spec_from_file_location('hold_ui_admin', os.path.join(ROOT, 'admin_dashboard.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    monkeypatch.setattr(mod, 'table_exists', lambda name: True)
    return mod


def _main_function(name, **ns):
    node = next(n for n in ast.walk(ast.parse(_read('main.py')))
                if isinstance(n, ast.AsyncFunctionDef) and n.name == name)
    node.decorator_list = []
    exec(compile(ast.Module(body=[node], type_ignores=[]), 'main.py', 'exec'), ns)
    return ns[name]


class _HTTPError(Exception):
    def __init__(self, status_code, detail=None):
        super().__init__(status_code, detail)
        self.status_code = status_code


# ---------------------------------------------------------------- admin review list
STATS = {'total_profit': 0, 'platform_roi': 0}


def test_a_hold_row_and_an_ada_row_are_both_listed_and_rendered(db, admin):
    _position(db, 10, status='needs_review')
    _hold(db, 11, status='needs_review')
    by_id = {p['id']: p for p in admin.get_positions_needing_review()}
    assert set(by_id) == {10, 11}
    hold, ada = by_id[11], by_id[10]
    assert hold['tp'] is None and hold['reward_amount'] == 0 and hold['risk_amount'] == pytest.approx(200.0)
    assert hold['reason'] == 'BNB hold ended without a known exit: check the account'
    assert ada['reason'] == 'Manual close detected (both TP/SL canceled)'
    assert ada['tp'] == 0.6 and ada['reward_amount'] == pytest.approx(10.0)
    page = admin.generate_admin_html([], [], STATS, list(by_id.values()))
    assert 'BNB/USDT' in page and 'ADA/USDT' in page and '$0.60' in page
    assert '<span style="color: #10b981">-</span>' in page


def test_a_row_with_no_entry_price_is_still_listed_with_dashes(db, admin):
    _hold(db, 11, status='needs_review', entry_fill_price=None, leverage=None)
    pos, = admin.get_positions_needing_review()
    assert pos['entry'] is None and pos['risk_amount'] == 0 and pos['reward_amount'] == 0
    page = admin.generate_admin_html([], [], STATS, [pos])
    assert '<td>-</td>' in page and '$500.00' in page


def test_one_bad_row_is_logged_and_the_others_still_show(db, admin, capsys):
    _position(db, 10, status='needs_review', quantity='not a number')
    _hold(db, 11, status='needs_review')
    assert [p['id'] for p in admin.get_positions_needing_review()] == [11]
    assert '10' in capsys.readouterr().out


def test_database_text_is_escaped_on_the_admin_page(admin):
    bad = '<img src=x onerror=alert(1)>"\''
    pos = dict(id=1, email=bad, side=bad, symbol=bad, quantity=1.0, leverage=1.0, entry=1.0, tp=None, sl=1.0,
               opened_at=None, reason=bad)
    user = dict(id=1, agent_status='active', status_emoji='x', status_text='y', email=bad, api_key=bad,
                wallet_display=bad, hl_wallet_address=bad, total_trades=0, total_profit=0.0)
    error = dict(error_type=bad, error_message=bad, email=bad, api_key=bad, timestamp=None)
    tiers = {'team': [user], 'vip': [user], 'standard': [user]}
    page = admin.generate_admin_html([user], [error], STATS, [pos], tiers)
    assert '<img' not in page and '&lt;img' in page


# ---------------------------------------------------------------- delete-review-position
def _delete(db, monkeypatch, pid):
    monkeypatch.setitem(sys.modules, 'psycopg2', _fake_psycopg2(db))
    fn = _main_function('delete_review_position', HTTPException=_HTTPError, Header=lambda *a: None, Optional=type(
        'O', (), {'__class_getitem__': classmethod(lambda c, i: i)}), DATABASE_URL='x',
        admin_password_ok=lambda key: True)
    return asyncio.run(fn(pid, x_admin_key='k'))


def test_deleting_a_reviewed_hold_writes_the_sitout(db, monkeypatch):
    _hold(db, 11, status='needs_review')
    assert _delete(db, monkeypatch, 11)['status'] == 'success'
    assert _rows(db, 'SELECT id FROM open_positions') == []
    assert _rows(db, 'SELECT user_id, master_trade_id, reason FROM hold_sitouts') == [(1, 'bnb-1', 'REVIEW_DELETED')]


def test_deleting_a_hold_that_already_sits_out_keeps_the_first_reason(db, monkeypatch):
    _hold(db, 11, status='needs_review')
    _insert(db, 'hold_sitouts', user_id=1, master_trade_id='bnb-1', reason='NEEDS_REVIEW')
    assert _delete(db, monkeypatch, 11)['status'] == 'success'
    assert _rows(db, 'SELECT reason FROM hold_sitouts') == [('NEEDS_REVIEW',)]


def test_deleting_an_ada_row_or_a_hold_without_a_trade_id_writes_no_sitout(db, monkeypatch):
    _position(db, 10, status='needs_review')
    _insert(db, 'signals', id=3, master_trade_id=None)
    _hold(db, 11, status='needs_review', signal_id=3)
    assert _delete(db, monkeypatch, 10)['status'] == 'success'
    assert _delete(db, monkeypatch, 11)['status'] == 'success'
    assert _rows(db, 'SELECT * FROM hold_sitouts') == []


def test_an_open_hold_is_not_deleted_and_gets_no_sitout(db, monkeypatch):
    _hold(db, 11)
    with pytest.raises(_HTTPError) as e:
        _delete(db, monkeypatch, 11)
    assert e.value.status_code == 404
    assert _rows(db, 'SELECT id FROM open_positions') == [(11,)]
    assert _rows(db, 'SELECT * FROM hold_sitouts') == []


def test_a_failed_sitout_insert_deletes_nothing(db, monkeypatch):
    _hold(db, 11, status='needs_review')
    conn = _open(db)
    conn.execute('DROP TABLE hold_sitouts')
    conn.commit()
    conn.close()
    with pytest.raises(_HTTPError) as e:
        _delete(db, monkeypatch, 11)
    assert e.value.status_code == 500
    assert _rows(db, 'SELECT id FROM open_positions') == [(11,)]


# ---------------------------------------------------------------- GET /api/portfolio/open-positions
class _AsyncConn:
    def __init__(self, path):
        self.conn = _open(path)

    def _run(self, sql, args):
        return self.conn.execute(re.sub(r'\$(\d+)', r'?\1', sql), args).fetchall()

    async def fetch(self, sql, *args):
        return self._run(sql, args)

    async def fetchrow(self, sql, *args):
        rows = self._run(sql, args)
        return rows[0] if rows else None

    async def fetchval(self, sql, *args):
        rows = self._run(sql, args)
        return rows[0][0] if rows else None

    async def close(self):
        self.conn.close()


def _api(db):
    errors = []

    async def connect(url):
        return _AsyncConn(db)

    async def log_error(*a):
        errors.append(a)

    fn = _main_function('get_open_positions', Request=object, HTTPException=_HTTPError, os=os, traceback=traceback,
                        asyncpg=types.SimpleNamespace(connect=connect), log_error_to_db_global=log_error)
    request = types.SimpleNamespace(query_params={'key': 'nk_' + 'a' * 30}, headers={})
    try:
        return asyncio.run(fn(request))
    except _HTTPError:
        raise AssertionError(errors)


def test_the_endpoint_names_only_model_columns_and_keeps_its_keys(db):
    _position(db, 10)
    _hold(db, 11)
    out = _api(db)
    assert out['count'] == 2 and out['hold_open'] is True
    by_id = {p['id']: p for p in out['positions']}
    hold = by_id[11]
    assert hold['kind'] == 'hold' and by_id[10]['kind'] == 't1'
    assert hold['target_tp'] is None and hold['target_sl'] == 500.0
    assert hold['filled_quantity'] == hold['quantity'] == 2.0
    assert hold['avg_entry_price'] == hold['entry_fill_price'] == 600.0
    assert hold['fill_count'] == 1 and hold['first_fill_at'] is None
    assert hold['opened_at'] == '2026-12-20T01:00:00Z'


def test_a_null_kind_reads_as_t1(db):
    _position(db, 10, kind=None)
    out = _api(db)
    assert out['positions'][0]['kind'] == 't1' and out['hold_open'] is False


@pytest.mark.parametrize('status,expected', [('open', True), ('needs_recovery', True), ('needs_review', False),
                                             ('closed', False), ('closed_manual', False)])
def test_hold_open_by_status(db, status, expected):
    _hold(db, 11, status=status)
    assert _api(db)['hold_open'] is expected


def test_hold_open_is_false_for_ada_only_and_for_another_users_hold(db):
    _position(db, 10)
    _position(db, 12, status='needs_recovery')
    _hold(db, 11, user_id=2)
    assert _api(db)['hold_open'] is False


# ---------------------------------------------------------------- the dashboard
def _dashboard():
    fn = next(n for n in ast.walk(ast.parse(_read('main.py')))
              if isinstance(n, ast.AsyncFunctionDef) and n.name == 'portfolio_dashboard')
    node = max((n for n in ast.walk(fn) if isinstance(n, ast.JoinedStr)), key=lambda n: len(n.values))
    # eval: this repo's own f-string literal, no builtins, only api_key in scope (the CLAUDE.md render test)
    return eval(compile(ast.Expression(node), 'main.py', 'eval'), {'__builtins__': {}}, {'api_key': 'nk_x'})


def test_the_warning_is_in_the_page_once_hidden_and_above_the_list():
    page = _dashboard()
    flat = ' '.join(page.split())
    assert flat.count(WARNING) == 1
    tag = re.search(r'<div id="hold-warning"[^>]*>', page)
    assert tag and 'display: none' in tag.group(0)
    assert page.count('id="hold-warning"') == 1
    assert tag.start() < page.index('id="open-positions-list"')
    body = page[tag.end():page.index('</div>', tag.end())]
    assert ' '.join(body.split()) == WARNING                    # plain text, no markup


def _node(args, script=None):
    exe = shutil.which('node')
    if not exe:
        pytest.skip('node is not installed')
    return subprocess.run([exe] + args, input=script, capture_output=True, text=True, encoding='utf-8', timeout=40,
                          creationflags=getattr(subprocess, 'CREATE_NO_WINDOW', 0))


def test_the_dashboard_javascript_parses(tmp_path):
    scripts = re.findall(r'<script>(.*?)</script>', _dashboard(), re.S)
    assert scripts
    for i, source in enumerate(scripts):
        path = tmp_path / ('s%d.js' % i)
        path.write_text(source, encoding='utf-8')
        done = _node(['--check', str(path)])
        assert done.returncode == 0, done.stderr


def _warning_after(*replies):
    """Run the page's own loadPositions over these replies (None = the fetch fails); the display after each."""
    page = _dashboard()
    start = page.index('async function loadPositions()')
    source = page[start:page.index('// Live price updates for open positions', start)]
    script = """
const els = {};
const document = { getElementById: id => els[id] || (els[id] = { style: {}, innerHTML: '', textContent: '' }) };
document.getElementById('hold-warning').style.display = 'none';
const window = {}; const currentApiKey = 'nk_x'; const updateLivePrices = () => {};
console.error = () => {};
let reply;
const fetch = async () => { if (reply === null) throw new Error('down'); return { json: async () => reply }; };
%s
(async () => {
  const seen = [];
  for (reply of %s) { await loadPositions(); seen.push(els['hold-warning'].style.display); }
  process.stdout.write(JSON.stringify(seen));
})();
""" % (source, json.dumps(list(replies)))
    done = _node(['-'], script)
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


def test_the_warning_shows_only_while_hold_open_and_survives_an_error():
    row = {'id': 1, 'symbol': 'BNB/USDT', 'hl_coin': 'BNB', 'side': 'BUY', 'quantity': 2, 'entry_fill_price': 600}
    filled = {'status': 'success', 'positions': [row], 'count': 1, 'hold_open': True}
    empty = {'status': 'success', 'positions': [], 'count': 0, 'hold_open': True}
    over = {'status': 'success', 'positions': [row], 'count': 1, 'hold_open': False}
    failed = {'detail': 'boom'}
    seen = _warning_after(filled, None, failed, over, empty, None, failed,
                          {'status': 'success', 'positions': [], 'count': 0, 'hold_open': False})
    shown = [s != 'none' for s in seen]
    assert shown == [True, True, True, False, True, True, True, False]
