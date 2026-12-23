"""
Parity spec 2026-12-22 task 1.11: /api/setup-agent proves the key before it stores anything, /api/broadcast-signal
writes the signal and its deliveries in one commit, a BNB CLOSE is always accepted; plus the hl_account helpers.
Endpoints run through fastapi's TestClient on SQLite (real SQL); Hyperliquid is tests/fakes/fake_hl.
"""
import logging
import os

import pytest
from cryptography.fernet import Fernet
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event, text
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from tests.fakes import fake_hl
from tests.fakes.fake_hl import venue  # noqa: F401  (pytest fixture)

import close_guard as cg
import follower_endpoints as fe
import follower_guard
import follower_models as fm
import hl_account
import hl_rate
import hosted_trading_loop as htl

MASTER_KEY = 'test-master-key-1b'
NOW_MS = 1_790_000_000_000
MAIN = '0x' + 'ab' * 20
OTHER = '0x' + 'cd' * 20
OLD_KEY = '0x' + '1' * 64
NEW_KEY = '0x' + '2' * 64


def address_of(key):
    return fake_hl.Account.from_key(key).address


@pytest.fixture
def cipher(monkeypatch):
    c = Fernet(Fernet.generate_key())
    monkeypatch.setattr(fm, 'cipher', c)
    return c


@pytest.fixture
def app(monkeypatch, tmp_path, venue, cipher):
    engine = create_engine('sqlite://', connect_args={'check_same_thread': False}, poolclass=StaticPool)
    fm.Base.metadata.create_all(engine)
    with engine.begin() as c:
        c.execute(text('CREATE UNIQUE INDEX ux_signals_master_trade_id ON signals(master_trade_id) '
                       'WHERE master_trade_id IS NOT NULL'))
    session = sessionmaker(bind=engine)()
    api = FastAPI()
    api.include_router(fe.router)
    api.dependency_overrides[fe.get_db] = lambda: session
    monkeypatch.setattr(fe, 'MASTER_API_KEY', MASTER_KEY)
    monkeypatch.setattr(fe, '_setup_last', {})
    monkeypatch.setattr(fe, '_setup_running', [])
    monkeypatch.setattr(fe, '_now_ms', lambda: NOW_MS)
    monkeypatch.setattr(htl, '_CLOSE_LOG', cg.CloseEventLog(
        str(tmp_path / 'close.jsonl'), venue='hyperliquid', service='t', config=htl.close_flags(), host='h',
        code_sha='s', free_bytes_fn=lambda d: 10 ** 12))
    monkeypatch.delenv('HL_ACCOUNT_MODES_ACCEPTED', raising=False)
    monkeypatch.delenv('CLOSE_KNOWN_SYMBOLS', raising=False)
    client = TestClient(api, raise_server_exceptions=False)
    client.session, client.engine, client.venue = session, engine, venue
    return client


def q(client, sql, **params):
    with client.engine.connect() as c:
        return [dict(r._mapping) for r in c.execute(text(sql), params)]


def add_user(client, uid=1, wallet=None, key=None, **kw):
    user = fm.User(id=uid, api_key='nk_%d' % uid, email='u%d@example.com' % uid, **kw)
    if wallet:
        user.set_hl_credentials(key, wallet)
    client.session.add(user)
    client.session.commit()
    return user


def add_row(client, uid=1, status='open'):
    client.session.add(fm.OpenPosition(user_id=uid, entry_order_id='E1', symbol='ADA/USDT', hl_coin='ADA',
                                       side='BUY', quantity=100.0, target_tp=0.55, target_sl=0.45, status=status))
    client.session.commit()


def setup(client, key=NEW_KEY, wallet=MAIN, uid=1):
    return client.post('/api/setup-agent', json={'hl_private_key': key, 'hl_wallet_address': wallet},
                       headers={'X-API-Key': 'nk_%d' % uid})


def roles(client, agent_for=MAIN, main_role='user', key=NEW_KEY):
    """userRole: `key`'s address is an agent of `agent_for`; every other address answers `main_role`."""
    agent = address_of(key).lower()

    def answer(address):
        if address.lower() == agent:
            return {'role': 'agent', 'data': {'user': agent_for}}
        return {'role': main_role}
    client.venue.script('user_role', answer)


def stored(client, cipher, uid=1):
    [r] = q(client, 'SELECT hl_private_key_encrypted AS k, hl_wallet_address AS w, credentials_set AS s '
                    'FROM follower_users WHERE id = :i', i=uid)
    return (None if r['k'] is None else cipher.decrypt(r['k'].encode()).decode()), r['w']


# ================================================================ setup: the key must be proven
def test_an_approved_agent_is_stored(app, cipher):
    add_user(app)
    roles(app)
    r = setup(app)
    assert r.status_code == 200, r.text
    assert r.json()['status'] == 'success' and 'warning' not in r.json()
    assert stored(app, cipher) == (NEW_KEY, MAIN)


def test_the_main_wallets_own_key_needs_no_agent_approval(app, cipher):
    add_user(app)
    main = address_of(NEW_KEY)
    assert setup(app, wallet=main).status_code == 200
    assert stored(app, cipher) == (NEW_KEY, main)


@pytest.mark.parametrize('role', [{'role': 'agent', 'data': {'user': OTHER}}, {'role': 'missing'}, {'role': 'user'},
                                  {'role': 'vault'}, {'role': 'subAccount', 'data': {'master': MAIN}}])
def test_a_key_that_may_not_trade_for_the_wallet_is_400(app, cipher, role):
    add_user(app, wallet=MAIN, key=OLD_KEY)
    app.venue.script('user_role', lambda a: role)
    r = setup(app)
    assert r.status_code == 400 and 'API wallet' in r.json()['detail']
    assert stored(app, cipher) == (OLD_KEY, MAIN)


@pytest.mark.parametrize('call', ['user_role', 'query_user_abstraction_state'])
@pytest.mark.parametrize('reply', [TimeoutError('read timed out'), None, {'error': 'Could not parse JSON: x'}])
def test_hl_unreadable_is_503_and_the_old_credentials_are_kept(app, cipher, call, reply):
    add_user(app, wallet=OTHER, key=OLD_KEY)
    if call != 'user_role':
        roles(app)
    app.venue.script(call, lambda *a: reply)
    r = setup(app)
    assert r.status_code == 503, r.text
    assert 'try again' in r.json()['detail']
    assert stored(app, cipher) == (OLD_KEY, OTHER)


def test_hl_down_before_any_call_is_503(app, cipher):
    add_user(app)
    app.venue.script('spot_meta', lambda *a: ConnectionError('down'))
    assert setup(app).status_code == 503
    assert stored(app, cipher) == (None, None)


@pytest.mark.parametrize('main_role', ['vault', 'subAccount', 'agent'])
def test_a_vault_sub_account_or_api_wallet_address_is_refused(app, cipher, main_role):
    add_user(app)
    roles(app, main_role=main_role)
    r = setup(app)
    assert r.status_code == 400 and 'main' in r.json()['detail']
    assert stored(app, cipher) == (None, None)


@pytest.mark.parametrize('mode', ['unifiedAccount', 'portfolioMargin', 'default', 'dexAbstraction', 'somethingNew'])
def test_a_first_time_wallet_in_an_unaccepted_mode_is_refused(app, cipher, mode):
    add_user(app)
    roles(app)
    app.venue.script('query_user_abstraction_state', lambda a: mode)
    r = setup(app)
    assert r.status_code == 400 and 'Standard' in r.json()['detail']
    assert stored(app, cipher) == (None, None)


def test_a_mode_named_in_the_env_is_accepted(app, cipher, monkeypatch):
    monkeypatch.setenv('HL_ACCOUNT_MODES_ACCEPTED', 'disabled, default')
    add_user(app)
    roles(app)
    app.venue.script('query_user_abstraction_state', lambda a: 'default')
    assert setup(app).status_code == 200


@pytest.mark.parametrize('mode', ['unifiedAccount', TimeoutError('read timed out')])
def test_a_proven_renewal_of_the_stored_wallet_is_always_stored(app, cipher, mode):
    """ATTACK 4: unified account with an open row, same-wallet renewal -> 200 and the CLOSE signs with the new key."""
    add_user(app, wallet=MAIN.upper().replace('0X', '0x'), key=OLD_KEY)
    add_row(app)
    roles(app, main_role='vault')     # the main address is not re-judged on a renewal either
    app.venue.script('query_user_abstraction_state', lambda a: mode)
    r = setup(app)
    assert r.status_code == 200, r.text
    assert 'warning' in r.json()
    user = app.session.get(fm.User, 1)
    assert user.get_hl_credentials() == (NEW_KEY, MAIN)


@pytest.mark.parametrize('mode, text_', [('unifiedAccount', 'MSG_MODE_WARNING'),
                                         (TimeoutError('read timed out'), 'MSG_MODE_UNREAD')])
def test_the_renewal_warning_says_whether_the_mode_was_read(app, cipher, mode, text_):
    add_user(app, wallet=MAIN, key=OLD_KEY)
    roles(app)
    app.venue.script('query_user_abstraction_state', lambda a: mode)
    assert setup(app).json()['warning'] == getattr(fe, text_)
    assert fe.MSG_MODE_UNREAD != fe.MSG_MODE_WARNING and 'could not' in fe.MSG_MODE_UNREAD


def test_the_setup_page_shows_the_warning_and_does_not_redirect_over_it():
    with open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'setup.html'),
              encoding='utf-8') as f:
        page = f.read()
    assert 'if (data.warning)' in page and "showAlert(warningBox(data.warning), 'info')" in page


def test_a_renewal_is_not_blocked_by_another_accounts_unpaid_invoice(app, cipher):
    add_user(app, wallet=MAIN, key=OLD_KEY)
    add_user(app, uid=2, wallet=MAIN, key=OLD_KEY, suspension_reason='unpaid invoice')
    roles(app)
    assert setup(app).status_code == 200
    assert stored(app, cipher) == (NEW_KEY, MAIN)


def owe(client, uid):
    with client.engine.begin() as c:
        c.execute(text("UPDATE follower_users SET pending_invoice_id = 'ch_owed' WHERE id = :u"), {'u': uid})


@pytest.mark.parametrize('typed', [MAIN, '0x' + 'AB' * 20, '0x' + 'aB' * 20])
@pytest.mark.parametrize('prefilled', [False, True])
def test_a_new_account_on_a_wallet_with_unpaid_invoices_is_refused(app, cipher, prefilled, typed):
    """Sign-up stores a typed wallet without proof: that is never a renewal, and letter case never hides the debt."""
    add_user(app, uid=2, wallet=MAIN, key=OLD_KEY)
    owe(app, 2)
    add_user(app, **({'hl_wallet_address': typed} if prefilled else {}))
    roles(app)
    r = setup(app, wallet=typed)
    assert r.status_code == 403, r.text
    assert stored(app, cipher)[0] is None


def test_the_debt_is_found_behind_another_clean_account(app, cipher):
    add_user(app, uid=2, wallet=MAIN, key=OLD_KEY)
    add_user(app, uid=3, wallet=MAIN, key=OLD_KEY)
    owe(app, 3)
    add_user(app)
    roles(app)
    assert setup(app).status_code == 403


def test_repeated_setup_is_slowed_down_before_asking_hyperliquid(app, cipher):
    add_user(app)
    roles(app, agent_for=OTHER)
    assert setup(app).status_code == 400
    asked = len(app.venue.calls)
    r = setup(app)
    assert r.status_code == 429 and len(app.venue.calls) == asked


@pytest.mark.parametrize('busy', ['spent', 'running'])
def test_many_new_setups_stay_inside_their_share_and_never_block_a_renewal(app, cipher, monkeypatch, busy):
    add_user(app)
    add_user(app, uid=2, wallet=MAIN, key=OLD_KEY)
    roles(app)
    if busy == 'spent':
        monkeypatch.setattr(hl_rate, 'window', lambda: (300, 0, {'setup': 300}))
    else:
        monkeypatch.setattr(fe, '_setup_running', [(8, 'setup'), (9, 'setup')])
    assert setup(app).status_code == 429 and not app.venue.calls
    assert setup(app, uid=2).status_code == 200
    assert fe._setup_running == ([] if busy == 'spent' else [(8, 'setup'), (9, 'setup')])


@pytest.mark.parametrize('open_trade', [True, False])
def test_renewals_have_a_share_too_unless_a_trade_is_open(app, cipher, monkeypatch, open_trade):
    add_user(app, wallet=MAIN, key=OLD_KEY)
    if open_trade:
        add_row(app)
    roles(app)
    monkeypatch.setattr(hl_rate, 'window', lambda: (300, 0, {'setup_renewal': 300}))
    assert setup(app).status_code == (200 if open_trade else 429)
    assert setup(app).status_code == 429          # one try a minute per customer, always


def test_the_overall_ceiling_counts_running_checks_of_both_kinds(app, cipher, monkeypatch):
    add_user(app)
    roles(app)
    monkeypatch.setattr(fe, '_setup_running', [(8, 'setup_renewal')])
    monkeypatch.setattr(hl_rate, 'window', lambda: (hl_rate.CEILING - fe.SETUP_WEIGHT - 10, 0, {}))
    assert setup(app).status_code == 429 and not app.venue.calls


def test_a_failed_check_frees_its_place(app, cipher):
    add_user(app)
    roles(app, agent_for=OTHER)
    assert setup(app).status_code == 400 and fe._setup_running == []


def test_setup_leaves_the_shared_budget_to_trading(app, cipher, monkeypatch):
    add_user(app)
    roles(app)
    monkeypatch.setattr(hl_rate, 'window', lambda: (hl_rate.CEILING - 10, 0, {}))
    r = setup(app)
    assert r.status_code == 429 and not app.venue.calls


@pytest.mark.parametrize('status', ['open', 'needs_recovery'])
def test_a_different_wallet_with_an_active_row_is_refused(app, cipher, status):
    add_user(app, wallet=OTHER, key=OLD_KEY)
    add_row(app, status=status)
    roles(app)
    r = setup(app)
    assert r.status_code == 409 and 'open trade' in r.json()['detail']
    assert stored(app, cipher) == (OLD_KEY, OTHER)


def test_a_row_opened_while_hl_was_being_asked_still_refuses_the_change(app, cipher):
    add_user(app, wallet=OTHER, key=OLD_KEY)
    roles(app)

    def open_row_now(address):
        with app.engine.begin() as c:
            c.execute(text("INSERT INTO open_positions (user_id, entry_order_id, symbol, hl_coin, side, quantity, "
                           "target_tp, target_sl, status) VALUES (1, 'E', 'ADA/USDT', 'ADA', 'BUY', 1, 1, 1, 'open')"))
        return NotImplemented
    app.venue.script('query_user_abstraction_state', open_row_now)
    assert setup(app).status_code == 409
    assert stored(app, cipher) == (OLD_KEY, OTHER)


def test_a_closed_row_does_not_block_a_wallet_change(app, cipher):
    add_user(app, wallet=OTHER, key=OLD_KEY)
    add_row(app, status='closed')
    roles(app)
    assert setup(app).status_code == 200
    assert stored(app, cipher) == (NEW_KEY, MAIN)


def test_hl_calls_have_a_timeout_are_charged_and_run_off_the_event_loop(app, monkeypatch):
    import threading
    seen = {}

    class Recording(fake_hl.Info):
        def __init__(self, *a, **kw):
            seen['timeout'] = kw.get('timeout')
            super().__init__(*a, **kw)

        def user_role(self, user):
            seen['thread'] = threading.current_thread()
            return super().user_role(user)
    monkeypatch.setattr(fe, 'Info', Recording)

    async def loop_thread():
        return threading.current_thread()
    app.app.add_api_route('/_thread', loop_thread)
    add_user(app)
    roles(app)
    with app:
        event_loop_thread = app.portal.call(threading.current_thread)
        assert setup(app).status_code == 200
    assert seen['timeout'] == 10 and seen['thread'] is not event_loop_thread
    assert hl_rate.window()[0] >= app.venue.weight > 0


@pytest.mark.parametrize('where', ['from_key', 'user_role', 'commit'])
def test_key_material_never_reaches_the_reply_or_the_log(app, cipher, monkeypatch, caplog, where):
    add_user(app)
    roles(app)
    boom = ValueError('bad thing ' + NEW_KEY)

    def raise_it(*a, **k):
        raise boom
    if where == 'from_key':
        monkeypatch.setattr(fe.Account, 'from_key', raise_it)
    elif where == 'user_role':
        app.venue._scripts.clear()
        app.venue.script('user_role', lambda a: boom)
    else:
        monkeypatch.setattr(app.session, 'commit', raise_it)
    with caplog.at_level(logging.DEBUG):
        r = setup(app)
    assert r.status_code >= 400
    assert NEW_KEY not in r.text and NEW_KEY[2:] not in caplog.text
    assert stored(app, cipher) == (None, None)


@pytest.mark.parametrize('wallet', ['0x' + 'z' * 40, '0x' + 'a' * 39, 'a' * 42])
def test_a_malformed_wallet_address_is_400_without_asking_hl(app, wallet):
    add_user(app)
    assert setup(app, wallet=wallet).status_code == 400
    assert app.venue.calls == []


# ================================================================ broadcast-signal: one commit
ENTRY = {'action': 'BUY', 'symbol': 'ADA/USDT', 'entry_price': 0.5, 'stop_loss': 0.45, 'take_profit': 0.55,
         'leverage': 2, 'risk_pct': 0.01}
V2 = dict(ENTRY, protocol=2, master_trade_id='e' * 32)


def broadcast(client, body):
    return client.post('/api/broadcast-signal', json=body, headers={'x-master-key': MASTER_KEY})


@pytest.mark.parametrize('body', [V2, ENTRY], ids=['v2', 'v1'])
def test_a_crash_while_writing_deliveries_leaves_nothing_and_the_retry_delivers_to_everyone(app, body):
    for uid in (1, 2, 3):
        add_user(app, uid=uid)

    def die(conn, cursor, statement, parameters, context, executemany):
        if statement.startswith('INSERT INTO signal_deliveries'):
            raise RuntimeError('process died')
    event.listen(app.engine, 'before_cursor_execute', die)
    assert broadcast(app, body).status_code == 500
    assert q(app, 'SELECT * FROM signals') == [] and q(app, 'SELECT * FROM signal_deliveries') == []

    event.remove(app.engine, 'before_cursor_execute', die)
    r = broadcast(app, body)
    assert r.status_code == 200, r.text
    assert r.json()['delivered_to'] == 3 and r.json().get('duplicate') is not True
    [sig] = q(app, 'SELECT id, signal_id FROM signals')
    assert sig['signal_id'] == r.json()['signal_id']
    rows = q(app, 'SELECT signal_id, user_id FROM signal_deliveries ORDER BY user_id')
    assert rows == [{'signal_id': sig['id'], 'user_id': u} for u in (1, 2, 3)]
    if body is V2:
        again = broadcast(app, body)
        assert again.json()['duplicate'] is True and again.json()['delivered_to'] == 0
        assert len(q(app, 'SELECT * FROM signal_deliveries')) == 3


# ================================================================ CLOSE symbols
def close(client, symbol):
    return client.post('/api/broadcast-close', headers={'x-master-key': MASTER_KEY}, json={
        'protocol': 2, 'action': 'CLOSE', 'master_trade_id': 'a' * 32, 'symbol': symbol, 'side': 'BUY',
        'reason': 'leader_exit', 'master_closed_ms': NOW_MS - 1000})


@pytest.mark.parametrize('env', [None, 'ADA/USDT', 'SOL/USDT'])
@pytest.mark.parametrize('symbol', ['ADA/USDT', 'BNB/USDT'])
def test_ada_and_bnb_closes_are_always_accepted(app, monkeypatch, env, symbol):
    if env:
        monkeypatch.setenv('CLOSE_KNOWN_SYMBOLS', env)
    assert close(app, symbol).status_code == 200


def test_a_btc_close_is_still_422(app):
    assert close(app, 'BTC/USDT').status_code == 422


# ================================================================ hl_account
@pytest.mark.parametrize('raw, expected', [(None, {'disabled'}), ('', {'disabled'}), (' , ', {'disabled'}),
                                           ('disabled,default', {'disabled', 'default'}), ('default', {'default'})])
def test_accepted_modes_parser(monkeypatch, raw, expected):
    if raw is None:
        monkeypatch.delenv('HL_ACCOUNT_MODES_ACCEPTED', raising=False)
    else:
        monkeypatch.setenv('HL_ACCOUNT_MODES_ACCEPTED', raw)
    assert hl_account.accepted_modes() == expected
    for mode in ('unifiedAccount', 'portfolioMargin', 'disabled', 'default', 'dexAbstraction', None):
        assert hl_account.mode_accepted(mode) is (mode in expected)


def test_hl_account_reads_are_none_when_unreadable(venue):
    info = fake_hl.Info()
    for reply in (TimeoutError('x'), None, {}, {'error': 'Could not parse JSON'}, '', 7):
        venue.script('query_user_abstraction_state', lambda a: reply, times=1)
        assert hl_account.read_account_mode(info, MAIN) is None
    for reply in (TimeoutError('x'), None, {}, {'role': 'somethingNew'}, {'role': 'agent'},
                  {'role': 'agent', 'data': {}}):
        venue.script('user_role', lambda a: reply, times=1)
        assert hl_account.may_trade_for(info, MAIN, OTHER) is None


def test_may_trade_for_ignores_letter_case(venue):
    info = fake_hl.Info()
    venue.script('user_role', lambda a: {'role': 'agent', 'data': {'user': MAIN}})
    assert hl_account.may_trade_for(info, MAIN.upper().replace('0X', '0x'), OTHER) is True
    assert hl_account.may_trade_for(info, MAIN, MAIN.upper().replace('0X', '0x')) is True


# ================================================================ setup while an entry is being placed
@pytest.fixture
def placing():
    """mark() puts user 1 in flight, as the trading loop does around an entry."""
    follower_guard._inflight.clear()
    yield lambda: follower_guard.mark(1)
    follower_guard._inflight.clear()


@pytest.mark.parametrize('when', ['before', 'during_the_checks'])
def test_a_new_wallet_is_refused_while_an_entry_is_placed(when, app, cipher, placing, monkeypatch):
    add_user(app, wallet=OTHER, key=OLD_KEY)
    roles(app)
    if when == 'before':
        placing()
    else:                                                  # the entry starts while setup is still checking
        async def check(*a):
            placing()
            return False, None
        monkeypatch.setattr(fe, 'check_wallet_abuse', check)
    r = setup(app)
    assert r.status_code == 409 and r.json()['detail'] == (
        'A trade is being placed on your account right now. Please try again in a minute.')
    assert stored(app, cipher) == (OLD_KEY, OTHER)


def test_a_key_renewal_is_stored_while_an_entry_is_placed(app, cipher, placing):
    add_user(app, wallet=MAIN, key=OLD_KEY)
    roles(app)
    placing()
    assert setup(app).status_code == 200
    assert stored(app, cipher) == (NEW_KEY, MAIN)


@pytest.mark.parametrize('other_token', [False, True])
def test_a_long_queue_does_not_open_the_wallet_race_again(other_token, app, cipher, monkeypatch):
    """ADA marks before it queues for the entry lock; a token stops counting after 600 s."""
    import asyncio

    from tests.fakes.fake_pool import FakeDB, FakePool
    from tests.test_entry_kill_recovery import make_signal, make_user

    monkeypatch.setenv('CREDENTIALS_ENCRYPTION_KEY', Fernet.generate_key().decode())
    monkeypatch.setenv('ENTRY_USER_ALLOWLIST', '*')
    own = Fernet(os.environ['CREDENTIALS_ENCRYPTION_KEY'].encode())
    add_user(app, wallet=OTHER, key=OLD_KEY)
    roles(app)
    db = FakeDB()
    user = make_user(db, lambda k: own.encrypt(k.encode()).decode(), uid=1)
    signal = make_signal(db, uid=1)
    now = [1000.0]
    monkeypatch.setattr(follower_guard, '_clock', lambda: now[0])
    follower_guard._inflight.clear()
    replies, others = [], []

    def at_the_read(when, kind, sql):
        if 'hle:creds' in sql and not replies:
            replies.append(setup(app))
    db.hook = at_the_read

    async def scenario():
        loop = htl.HostedTradingLoop(FakePool(db))
        await loop._entry_lock.acquire()                   # somebody else's entry
        trade = asyncio.ensure_future(loop.execute_trade(user, signal))
        await asyncio.sleep(0.05)
        now[0] += 601
        if other_token:                                    # another execution's newer token: not ours to clear
            others.append(follower_guard.mark(1))
            follower_guard._inflight[1][others[0]] = (now[0], None)
        loop._entry_lock.release()
        await trade
    asyncio.run(scenario())
    assert follower_guard._inflight.get(1, {}).keys() == set(others)      # ours left nothing, theirs stays
    follower_guard._inflight.clear()
    [r] = replies
    assert r.status_code == 409 and r.json()['detail'] == fe.MSG_ENTRY_RUNNING
    assert stored(app, cipher) == (OLD_KEY, OTHER)
