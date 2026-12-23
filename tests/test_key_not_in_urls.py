"""
The service key leaves the address bar (static/key_intake.js), the other pages never put it back, and the open pages give nothing
away (owner 2026-12-23). The JavaScript runs in node against small stand-ins for the browser.
"""
import ast
import asyncio
import json
import os
import re
import shutil
import subprocess
import sys
import types

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
INTAKE = '<script src="/static/key_intake.js"></script>'


def _read(name):
    with open(os.path.join(ROOT, name), encoding='utf-8') as f:
        return f.read()


def _node(script, arg):
    exe = shutil.which('node')
    assert exe, 'node is needed for this test'
    done = subprocess.run([exe, '-e', script], input=json.dumps(arg), capture_output=True, text=True, encoding='utf-8')
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout)


# ---------------------------------------------------------------- static/key_intake.js
RUN_INTAKE = r'''
const c = JSON.parse(require('fs').readFileSync(0, 'utf8'));
const store = Object.assign({}, c.stored || {});
const blocked = () => { throw new Error('blocked'); };
const localStorage = c.blocked ? {getItem: blocked, setItem: blocked}
  : {getItem: k => (k in store ? store[k] : null), setItem: (k, v) => { store[k] = v; }};
const u = new URL('https://x.test' + c.url);
const out = {replaced: null, reloads: 0};
const listeners = {};
const location = {pathname: u.pathname, search: u.search, hash: u.hash, reload: () => { out.reloads += 1; }};
const history = {replaceState: (a, b, url) => { out.replaced = url; }};
const window = {addEventListener: (name, fn) => { listeners[name] = fn; }};
new Function('window', 'location', 'history', 'localStorage', 'URLSearchParams', c.src)(
  window, location, history, localStorage, URLSearchParams);
out.fromUrl = window.nrKeyFromUrl;
out.key = window.nrKey();
out.stored = store.apiKey === undefined ? null : store.apiKey;
for (const h of c.changes || []) { location.hash = h; listeners.hashchange(); }
console.log(JSON.stringify(out));
'''


def intake(url, **over):
    return _node(RUN_INTAKE, dict(over, url=url, src=_read(os.path.join('static', 'key_intake.js'))))


@pytest.mark.parametrize('url, left, key', [
    ('/dashboard?key=nk_abc', '/dashboard', 'nk_abc'),
    ('/dashboard#key=nk_abc', '/dashboard', 'nk_abc'),
    ('/dashboard?key=nk_old#key=nk_new', '/dashboard', 'nk_new'),
    ('/dashboard?payment=success&key=nk_abc', '/dashboard?payment=success', 'nk_abc'),
    ('/setup?key=%20nk_abc%0A', '/setup', 'nk_abc'),
])
def test_the_key_is_taken_kept_and_removed_from_the_address(url, left, key):
    out = intake(url, stored={'apiKey': 'nk_before'})
    assert (out['replaced'], out['fromUrl'], out['key'], out['stored']) == (left, key, key, key)


@pytest.mark.parametrize('bad', ['abc', 'nk_', 'nk_a%27', 'nk_%3Cscript%3E', 'nk_a%20b', 'nk_' + 'x' * 201])
def test_a_bad_key_is_removed_and_not_stored(bad):
    out = intake('/dashboard?key=' + bad)
    assert (out['replaced'], out['fromUrl'], out['key'], out['stored']) == ('/dashboard', '', '', None)


@pytest.mark.parametrize('url', ['/dashboard', '/setup#funding-help', '/dashboard?payment=canceled'])
def test_an_address_without_a_key_is_left_alone(url):
    out = intake(url, stored={'apiKey': 'nk_before'})
    assert (out['replaced'], out['fromUrl'], out['key'], out['stored']) == (None, '', 'nk_before', 'nk_before')


def test_blocked_storage_keeps_the_key_from_the_address():
    assert intake('/dashboard?key=nk_abc', blocked=True)['key'] == 'nk_abc'
    assert intake('/dashboard', blocked=True)['key'] == ''


def test_a_key_link_opened_in_the_same_tab_reloads():
    assert intake('/dashboard', changes=['#funding-help', '#key=nk_abc'])['reloads'] == 1


# ---------------------------------------------------------------- setup.html and login.html
RUN_PAGE = r'''
const c = JSON.parse(require('fs').readFileSync(0, 'utf8'));
const store = {};
const localStorage = {getItem: k => (k in store ? store[k] : null), setItem: (k, v) => { store[k] = v; }};
const made = {};
const el = id => made[id] || (made[id] = {value: c.values[id] !== undefined ? c.values[id] : '0x1', style: {},
  classList: {add() {}, toggle() {}}});
const document = {getElementById: el, querySelector: () => el('.btn')};
const waits = [];
const window = {location: {href: null, search: '', hash: ''}, scrollTo() {}, nrKeyFromUrl: c.fromUrl,
  nrKey: () => c.fromUrl};
const fetch = async () => ({ok: c.ok, json: async () => c.reply});
const run = new Function('document', 'window', 'localStorage', 'fetch', 'setTimeout', 'URLSearchParams',
  c.src + '\nreturn ' + c.call + ';');
const fn = run(document, window, localStorage, fetch, f => waits.push(f), URLSearchParams);
const prefilled = el(c.field).value;
(async () => {
  el(c.field).value = c.typed;
  await fn({preventDefault() {}});
  waits.forEach(f => f());
  console.log(JSON.stringify({prefilled, stored: store.apiKey === undefined ? null : store.apiKey,
    href: window.location.href, alert: (made.alert || {}).innerHTML || ''}));
})();
'''


def run_page(name, call, field, typed, ok=True, reply=None, from_url='nk_link'):
    src = '\n'.join(re.findall(r'<script>(.*?)</script>', _read(name), re.S))
    return _node(RUN_PAGE, {'src': src, 'call': call, 'field': field, 'typed': typed, 'ok': ok,
                            'reply': reply or {'status': 'success'}, 'fromUrl': from_url,
                            'values': {field: ''}})


@pytest.mark.parametrize('name', ['setup.html', 'login.html'])
def test_the_page_reads_the_key_through_the_intake_and_builds_no_key_address(name):
    page = _read(name)
    assert '?key=' not in page and '&key=' not in page
    assert page.count(INTAKE) == 1
    at = page.index(INTAKE)
    assert page.index('<meta charset') < at < page.index('<style')
    assert '<link' not in page[:at]


def test_login_stores_the_typed_key_and_opens_the_dashboard():
    out = run_page('login.html', 'accessDashboard', 'apiKey', '  nk_typed ')
    assert (out['prefilled'], out['stored'], out['href']) == ('nk_link', 'nk_typed', '/dashboard')


def test_setup_stores_the_key_only_after_a_good_reply():
    out = run_page('setup.html', 'setupAgent', 'api-key', ' nk_typed ')
    assert (out['prefilled'], out['stored'], out['href']) == ('nk_link', 'nk_typed', '/dashboard')
    out = run_page('setup.html', 'setupAgent', 'api-key', 'nk_typed', ok=False, reply={'detail': 'no'})
    assert (out['stored'], out['href']) == (None, None)


def test_the_setup_warning_links_to_the_dashboard_without_the_key():
    out = run_page('setup.html', 'setupAgent', 'api-key', 'nk_typed', reply={'status': 'success', 'warning': 'Read me'})
    assert 'Read me' in out['alert'] and 'href="/dashboard"' in out['alert']
    assert (out['stored'], out['href']) == ('nk_typed', None)


# ---------------------------------------------------------------- main.py
def _tree():
    return ast.parse(_read('main.py'))


def _function(name, **ns):
    node = next(n for n in _tree().body if isinstance(n, ast.AsyncFunctionDef) and n.name == name)
    node.decorator_list = []
    exec(compile(ast.Module(body=[node], type_ignores=[]), 'main.py', 'exec'), ns)
    return ns[name]


class _HTTPException(Exception):
    def __init__(self, status_code, detail=None):
        super().__init__(status_code, detail)
        self.status_code = status_code


def test_the_built_in_login_page_stores_the_key_and_builds_no_key_address():
    def missing(*a, **k):
        raise FileNotFoundError
    page = asyncio.run(_function('login_page', HTMLResponse=lambda content=None, **k: content, open=missing)())
    assert '?key=' not in page
    submit = re.search(r'<form onsubmit="([^"]*)"', page).group(1)
    assert re.search(r"try \{.*localStorage\.setItem\('apiKey', .*\.value\.trim\(\)\).*\} catch", submit)
    assert submit.rstrip().endswith("window.location.href='/dashboard'")


def test_the_root_page_lists_no_endpoints():
    body = asyncio.run(_function('root')())
    assert body['status'] == 'online' and 'endpoints' not in body and body['user_links']


def test_the_test_email_needs_the_admin_password_before_anything_is_sent(monkeypatch):
    sent = []

    async def notify_admin(**kw):
        sent.append(kw)
        return True
    monkeypatch.setitem(sys.modules, 'order_utils', types.SimpleNamespace(notify_admin=notify_admin))
    route = _function('test_email', HTTPException=_HTTPException, admin_password_ok=lambda p: p == 'right')
    for wrong in ({}, {'password': 'wrong'}):
        with pytest.raises(_HTTPException) as e:
            asyncio.run(route(**wrong))
        assert e.value.status_code == 401
    assert sent == []
    assert sorted(asyncio.run(route(password='right'))) == ['status'] and len(sent) == 1


@pytest.mark.parametrize('waived, status', [(True, 'success'), (False, 'skipped'), (RuntimeError('boom'), None)])
def test_the_waive_route_calls_waive_invoice_and_closes_the_pool(waived, status):
    asked, closed = [], []

    class Pool:
        async def close(self):
            closed.append(True)

    async def create_pool(url):
        return Pool()

    class Billing:
        def __init__(self, pool):
            assert isinstance(pool, Pool)

        async def waive_invoice(self, user_id):
            asked.append(user_id)
            if isinstance(waived, Exception):
                raise waived
            return waived
    route = _function('admin_waive_invoice', HTTPException=_HTTPException, BillingServiceV2=Billing,
                      admin_password_ok=lambda p: p == 'right', DATABASE_URL='db',
                      asyncpg=types.SimpleNamespace(create_pool=create_pool))
    with pytest.raises(_HTTPException) as e:
        asyncio.run(route(7, password='wrong'))
    assert e.value.status_code == 401 and asked == []
    if status is None:
        with pytest.raises(_HTTPException) as e:
            asyncio.run(route(7, password='right'))
        assert e.value.status_code == 500
    else:
        assert asyncio.run(route(7, password='right'))['status'] == status
    assert asked == [7] and closed == [True]
