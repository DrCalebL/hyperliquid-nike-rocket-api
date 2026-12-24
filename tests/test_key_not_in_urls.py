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
# The two forms differ between the repos only in the names of the exchange fields, which are read from the page.
KEY_FIELD = 'api-key'
SWITCH = 'This link opens a different Nike Rocket account than the one saved in this browser. Switch to it?'
NOT_FOUND = 'This Nike Rocket key was not found. Check it and try again.'
NO_CHECK = 'Could not check your account. Nothing was sent. Please try again.'
MINE, THEIRS, TYPED = 'nk_' + 'v' * 43, 'nk_' + 'a' * 43, 'nk_' + 't' * 43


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
const out = {replaced: null, reloads: 0, asked: []};
const listeners = {};
const location = {pathname: u.pathname, search: u.search, hash: u.hash, reload: () => { out.reloads += 1; }};
const history = {replaceState: (a, b, url) => { out.replaced = url; }};
const window = {addEventListener: (name, fn) => { listeners[name] = fn; },
  confirm: m => { out.asked.push([m, out.replaced]); return c.answer !== false; }};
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
    ('/dashboard?key=' + MINE, '/dashboard', MINE),
    ('/dashboard#key=' + MINE, '/dashboard', MINE),
    ('/dashboard?key=' + THEIRS + '#key=' + MINE, '/dashboard', MINE),
    ('/dashboard?payment=success&key=' + MINE, '/dashboard?payment=success', MINE),
    ('/setup?key=%20' + MINE + '%0A', '/setup', MINE),
    ('/dashboard#key=nk_' + 'x' * 20, '/dashboard', 'nk_' + 'x' * 20),
    ('/dashboard#key=nk_' + 'x' * 200, '/dashboard', 'nk_' + 'x' * 200),
])
def test_the_key_is_taken_kept_and_removed_from_the_address(url, left, key):
    for stored in ({}, {'apiKey': key}):
        out = intake(url, stored=stored)
        assert (out['replaced'], out['fromUrl'], out['key'], out['stored']) == (left, key, key, key)
        assert out['asked'] == []


@pytest.mark.parametrize('bad', ['abc', 'nk_', 'nk_' + 'x' * 19, 'nk_' + 'x' * 30 + '%27', 'nk_%3Cscript%3E' + 'x' * 30,
                                 'nk_' + 'x' * 30 + '%20b', 'nk_' + 'x' * 201])
def test_a_bad_or_cut_off_key_is_removed_and_nothing_changes(bad):
    out = intake('/dashboard?key=' + bad)
    assert (out['replaced'], out['fromUrl'], out['key'], out['stored']) == ('/dashboard', '', '', None)
    out = intake('/dashboard#key=' + bad, stored={'apiKey': MINE})
    assert (out['fromUrl'], out['key'], out['stored'], out['asked']) == ('', MINE, MINE, [])


@pytest.mark.parametrize('url', ['/dashboard#key=', '/setup?key='])
def test_a_link_to_another_account_is_only_taken_after_a_yes(url):
    out = intake(url + THEIRS, stored={'apiKey': MINE}, answer=False)
    assert (out['fromUrl'], out['key'], out['stored']) == ('', MINE, MINE)
    assert out['asked'] == [[SWITCH, url.split('#')[0].split('?')[0]]]       # asked once, after the address was cleared
    out = intake(url + THEIRS, stored={'apiKey': MINE}, answer=True)
    assert (out['fromUrl'], out['key'], out['stored']) == (THEIRS, THEIRS, THEIRS)


@pytest.mark.parametrize('url', ['/dashboard', '/setup#funding-help', '/dashboard?payment=canceled'])
def test_an_address_without_a_key_is_left_alone(url):
    out = intake(url, stored={'apiKey': MINE})
    assert (out['replaced'], out['fromUrl'], out['key'], out['stored']) == (None, '', MINE, MINE)


def test_blocked_storage_keeps_the_key_from_the_address():
    assert intake('/dashboard?key=' + MINE, blocked=True)['key'] == MINE
    assert intake('/dashboard', blocked=True)['key'] == ''


def test_a_key_link_opened_in_the_same_tab_reloads():
    assert intake('/dashboard', changes=['#funding-help', '#key=nk_abc'])['reloads'] == 1


# ---------------------------------------------------------------- setup.html and login.html
RUN_PAGE = r'''
const c = JSON.parse(require('fs').readFileSync(0, 'utf8'));
const store = {};
const localStorage = {getItem: k => (k in store ? store[k] : null),
  setItem: (k, v) => { if (c.blocked) throw new Error('blocked'); store[k] = v; }};
const made = {}, events = [];
const el = id => made[id] || (made[id] = {value: c.values[id] !== undefined ? c.values[id] : '', style: {},
  classList: {add() {}, toggle() {}}});
const document = {getElementById: el, querySelector: () => el('.btn')};
const waits = [];
const window = {location: {href: null, search: '', hash: ''}, scrollTo() {}, nrKeyFromUrl: c.fromUrl,
  nrKey: () => c.fromUrl,
  confirm: m => { events.push({confirm: m}); el(c.field).value = 'nk_changed_after_the_check'; return c.answer; }};
const fetch = async (url, opts) => {
  events.push({url, method: opts.method || 'GET', headers: opts.headers, body: opts.body || null});
  if (url !== '/api/users/verify') return {ok: c.ok, status: c.ok ? 200 : 400, json: async () => c.reply};
  if (c.verify === 'network') throw new TypeError('failed to fetch');
  return {ok: c.verify === 200, status: c.verify, json: async () => ({email: c.email})};
};
const run = new Function('document', 'window', 'localStorage', 'fetch', 'setTimeout', 'URLSearchParams', 'confirm',
  c.src + '\nreturn ' + c.call + ';');
const fn = run(document, window, localStorage, fetch, f => waits.push(f), URLSearchParams, window.confirm);
const prefilled = el(c.field).value;
(async () => {
  el(c.field).value = c.typed;
  await fn({preventDefault() {}});
  waits.forEach(f => f());
  console.log(JSON.stringify({prefilled, events, stored: store.apiKey === undefined ? null : store.apiKey,
    href: window.location.href, alert: (made.alert || {}).innerHTML || '', kept: el(c.field).value,
    disabled: !!(made['.btn'] || {}).disabled}));
})();
'''
EMAIL = 'me@example.test'


def run_page(name, call, field, typed, **over):
    page = _read(name)
    ids = re.findall(r'<(?:input|textarea)\b[^>]*?\bid="([^"]+)"', page, re.S)
    assert field in ids
    values = {i: '0xSECRET-' + i for i in ids}
    values[field] = ''
    values.update({i.replace('.', ''): v for i, v in values.items()})
    src = '\n'.join(re.findall(r'<script>(.*?)</script>', page, re.S))
    case = {'src': src, 'call': call, 'field': field, 'typed': typed, 'values': values, 'ok': True,
            'reply': {'status': 'success'}, 'fromUrl': MINE, 'verify': 200, 'email': EMAIL, 'answer': True,
            'blocked': False}
    case.update(over)
    return _node(RUN_PAGE, case)


def setup(typed=TYPED, **over):
    return run_page('setup.html', 'setupAgent', KEY_FIELD, ' %s ' % typed, **over)


def posts(out):
    return [e for e in out['events'] if e.get('method') == 'POST']


@pytest.mark.parametrize('name', ['setup.html', 'login.html'])
def test_the_page_reads_the_key_through_the_intake_and_builds_no_key_address(name):
    page = _read(name)
    assert '?key=' not in page and '&key=' not in page
    assert page.count(INTAKE) == 1
    at = page.index(INTAKE)
    assert page.index('<meta charset') < at < page.index('<style')
    assert '<link' not in page[:at]


def test_login_stores_the_typed_key_and_opens_the_dashboard():
    out = run_page('login.html', 'accessDashboard', 'apiKey', '  %s ' % TYPED)
    assert (out['prefilled'], out['stored'], out['href']) == (MINE, TYPED, '/dashboard')


def test_login_with_blocked_storage_hands_the_key_over_after_the_hash():
    out = run_page('login.html', 'accessDashboard', 'apiKey', TYPED, blocked=True)
    assert out['href'] == '/dashboard#key=' + TYPED


def test_setup_asks_whose_account_it_is_before_anything_is_sent():
    out = setup()
    check, ask, post = out['events']
    assert check == {'url': '/api/users/verify', 'method': 'GET', 'headers': {'X-API-Key': TYPED}, 'body': None}
    assert EMAIL in ask['confirm'] and ask['confirm'].endswith('Is this your account?')
    assert post['method'] == 'POST' and post['headers']['X-API-Key'] == TYPED     # not what the field holds by now
    assert '0xSECRET' in post['body']
    assert (out['prefilled'], out['stored'], out['href']) == (MINE, TYPED, '/dashboard')


def test_setup_sends_nothing_when_the_account_is_not_the_customers():
    out = setup(answer=False)
    assert posts(out) == [] and len(out['events']) == 2
    assert (out['stored'], out['href'], out['disabled']) == (None, None, False)
    assert out['alert'].startswith('Nothing was sent.') and 'Safari or Chrome' in out['alert']
    assert '0xSECRET' not in json.dumps(out['events'])


@pytest.mark.parametrize('verify, message', [(401, NOT_FOUND), (404, NOT_FOUND), (500, NO_CHECK), (503, NO_CHECK),
                                             ('network', NO_CHECK)])
def test_setup_sends_nothing_when_the_key_cannot_be_checked(verify, message):
    out = setup(verify=verify)
    assert [e['url'] for e in out['events']] == ['/api/users/verify']
    assert '0xSECRET' not in json.dumps(out['events'])
    assert (out['alert'], out['stored'], out['disabled']) == (message, None, False)


def test_setup_stores_the_key_only_after_a_good_reply():
    out = setup(ok=False, reply={'detail': 'no'})
    assert len(posts(out)) == 1 and (out['stored'], out['href']) == (None, None)


def test_the_setup_warning_links_to_the_dashboard_without_the_key():
    out = setup(reply={'status': 'success', 'warning': 'Read me'})
    assert 'Read me' in out['alert'] and 'href="/dashboard"' in out['alert']
    assert (out['stored'], out['href']) == (TYPED, None)


def test_setup_with_blocked_storage_hands_the_key_over_after_the_hash():
    assert setup(blocked=True)['href'] == '/dashboard#key=' + TYPED
    out = setup(blocked=True, reply={'status': 'success', 'warning': 'Read me'})
    assert 'href="/dashboard#key=%s"' % TYPED in out['alert']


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


RUN_SUBMIT = r'''
const c = JSON.parse(require('fs').readFileSync(0, 'utf8'));
const out = {href: null, stored: null, prevented: false};
const localStorage = {setItem: (k, v) => { if (c.blocked) throw new Error('blocked'); out.stored = v; }};
const location = {set href(v) { out.href = v; }};
const document = {getElementById: () => ({value: c.typed})};
new Function('event', 'localStorage', 'window', 'document', c.src)(
  {preventDefault: () => { out.prevented = true; }}, localStorage, {location}, document);
console.log(JSON.stringify(out));
'''


def test_the_built_in_login_page_stores_the_key_and_builds_no_key_address():
    def missing(*a, **k):
        raise FileNotFoundError
    page = asyncio.run(_function('login_page', HTMLResponse=lambda content=None, **k: content, open=missing)())
    assert '?key=' not in page
    submit = re.search(r'<form onsubmit="([^"]*)"', page).group(1)
    for blocked, href in ((False, '/dashboard'), (True, '/dashboard#key=' + TYPED)):
        out = _node(RUN_SUBMIT, {'src': submit, 'blocked': blocked, 'typed': ' %s ' % TYPED})
        assert out == {'href': href, 'stored': None if blocked else TYPED, 'prevented': True}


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


@pytest.mark.parametrize('extra, closed', [({}, False), ({'entries_open': True}, False),
                                           ({'entries_open': False}, True)])
def test_setup_success_says_press_start_and_only_then_that_entries_are_closed(extra, closed):
    for more in ({}, {'warning': 'A note.'}):
        out = setup(reply=dict({'status': 'success', 'agent_status': 'starting'}, **extra, **more))
        assert 'press' in out['alert'] and 'Start' in out['alert']
        assert ('New trades are not open for your account yet' in out['alert']) is closed
        assert '5 minutes' not in out['alert']


def test_a_paused_account_is_not_told_to_press_start():
    out = setup(reply={'status': 'success', 'agent_status': 'paused', 'warning': 'Unpaid.'})
    assert 'Unpaid.' in out['alert'] and 'press' not in out['alert']


def test_the_setup_page_does_not_say_the_agent_starts_by_itself():
    page = _read('setup.html')
    assert 'start automatically' not in page and 'no action needed' not in page
    assert 'Saving your key does not start trading' in page
