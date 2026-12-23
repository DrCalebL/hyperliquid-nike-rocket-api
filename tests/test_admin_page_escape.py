"""Script injection on /admin (owner 2026-12-23)."""
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _src(name):
    with open(os.path.join(ROOT, name), encoding='utf-8') as f:
        return f.read()


# ---------------- Admin page: nothing a caller can influence reaches the page as HTML (owner 2026-12-23) ----------------
# POST /api/log-error needs no login, and the page holds the admin password, so a raw value there gives it away.

EVIL = '<script>x</script>"onx='


def _render(text):
    """generate_admin_html with `text` in every field that comes from the database."""
    import importlib
    import sys
    import types
    from datetime import datetime
    saved = {k: sys.modules.get(k) for k in ('psycopg2', 'admin_dashboard')}
    try:
        sys.modules.pop('admin_dashboard', None)
        if saved['psycopg2'] is None:
            sys.modules['psycopg2'] = types.ModuleType('psycopg2')
        page = importlib.import_module('admin_dashboard').generate_admin_html
        user = {'id': 1, 'email': text, 'api_key': text, 'agent_status': 'active', 'status_emoji': '', 'status_text': 'ok',
                'total_profit': 1.0, 'total_trades': 1, 'capital': 1.0, 'roi': 1.0, 'recent_errors': 0,
                'wallet_display': text, 'hl_wallet_address': text}
        error = {'error_type': text, 'error_message': text, 'api_key': text, 'email': text,
                 'timestamp': datetime(2026, 12, 23), 'context': None}
        pos = {'id': 1, 'email': text, 'side': text, 'symbol': text, 'quantity': 1.0, 'leverage': 10, 'entry': 1.0, 'tp': 1.0,
               'sl': 1.0, 'opened_at': None, 'reason': text}
        return page([user], [error], {}, [pos], {'team': [user], 'vip': [user], 'standard': [user]})
    finally:
        for name, mod in saved.items():
            sys.modules.pop(name, None)
            if mod is not None:
                sys.modules[name] = mod


def test_admin_page_escapes_every_database_value():
    clean, evil = _render('plain'), _render(EVIL)
    assert evil.count('<script') == clean.count('<script')
    assert '"onx=' not in evil
    assert '&lt;script&gt;' in evil


def test_no_raw_text_field_is_left_in_the_admin_template():
    import re
    assert not re.search(r"\{(user|pos|u)\['(email|side|symbol|reason)'\]\}", _src('admin_dashboard.py'))


def test_the_expiry_table_escapes_the_email_in_the_browser():
    page = _render('plain')
    assert '${f.email}' not in page
    assert """${String(f.email || '').replace(/[&<>"']/g, c => '&#' + c.charCodeAt(0) + ';')}""" in page
