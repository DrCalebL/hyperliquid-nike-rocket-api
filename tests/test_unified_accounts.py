"""
Hyperliquid unified accounts (spec 2026-12-23): off = as now; a mode nobody implemented is never accepted; in a
unified account the money is read from spotClearinghouseState; USDC that also backs something else refuses the entry.
"""
import asyncio
import json
import os
import sys
import time
import types

import pytest
from cryptography.fernet import Fernet

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_close import CloseDB
from tests.fakes.fake_hold import HoldDB, add_bnb, offer
from tests.fakes.fake_pool import FakeDB, FakePool
from tests.test_entry_kill_recovery import guardian, iocs, make_signal, make_user, rows, tick, wallet_of
from tests.test_master_close import arm, clog, monitor_row  # noqa: F401  (clog: pytest fixture)
from tests.test_setup_and_broadcast import MAIN, NEW_KEY, OLD_KEY, add_user, app, cipher, roles, stored  # noqa: F401
from tests.test_setup_and_broadcast import setup as post_setup

import follower_endpoints as fe
import follower_models as fm

import hl_account
import hl_rate
import hosted_trading_loop as htl
import order_utils
import position_guardian as pg
import position_monitor as pm

_no_asyncpg = 'asyncpg' not in sys.modules
try:
    import asyncpg  # noqa: F401
    _no_asyncpg = False
except ModuleNotFoundError:        # the gate venv has none; the modules below only need the name at import
    sys.modules.setdefault('asyncpg', types.ModuleType('asyncpg')).Pool = object

import balance_checker
import portfolio_api
from tools import chaos_follower, check_unified

if _no_asyncpg:                    # leave no stub behind for other test modules
    del sys.modules['asyncpg']

MODES = 'HL_ACCOUNT_MODES_ACCEPTED'
UID, WALLET = 7, wallet_of(7)


@pytest.fixture
def db():
    return FakeDB()


# ================================================================ step 1: only implemented modes are accepted
@pytest.mark.parametrize('raw, mode', [('portfolioMargin', 'portfolioMargin'), ('dexAbstraction', 'dexAbstraction'),
                                       ('brandNew', 'brandNew'), ('disabled,portfolioMargin', 'portfolioMargin')])
async def test_a_typed_mode_nobody_implemented_accepts_no_entry(raw, mode, db, venue, creds, notes, fast_sleep,
                                                               monkeypatch):
    monkeypatch.setenv(MODES, raw)
    assert hl_account.accepted_modes() == ({'disabled'} if raw.startswith('disabled') else frozenset())
    venue.script('query_user_abstraction_state', lambda a: mode)
    loop, user, signal = htl.HostedTradingLoop(FakePool(db)), make_user(db, creds), make_signal(db)
    assert await loop.execute_trade(user, signal) is False
    assert venue.order_calls() == [] and rows(db) == [] and db.errors('ENTRY_ACCOUNT_MODE_REFUSED')


@pytest.mark.parametrize('raw', ['portfolioMargin', 'dexAbstraction', 'brandNew'])
async def test_setup_refuses_a_typed_mode_nobody_implemented(raw, venue, monkeypatch):
    from fastapi import HTTPException

    monkeypatch.setattr(fe, '_setup_last', {})
    monkeypatch.setattr(fe, '_setup_running', [])
    monkeypatch.setenv(MODES, raw)
    venue.script('query_user_abstraction_state', lambda a: raw)
    wallet = fake_hl.Account.from_key('k' * 64).address
    with pytest.raises(HTTPException) as refused:
        await fe.verify_hl_credentials('k' * 64, wallet, False, 1, False)
    assert refused.value.status_code == 400


# ================================================================ off = as now (written down from 3400fa1)
class Screens:
    """The statements of the hourly balance check, answered from a list; writes are recorded."""

    def __init__(self, last=None, open_positions=0):
        self.last, self.open_positions, self.writes = last, open_positions, []

    def acquire(self):
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def fetchrow(self, sql, *args):
        return None if self.last is None else {'balance_usd': self.last}

    async def fetchval(self, sql, *args):
        return self.open_positions

    async def execute(self, sql, *args):
        self.writes.append(('snapshot' if 'portfolio_snapshots' in sql else args[2], args))


def traced(venue):
    """(ordered calls, venue weight, metered weight by source) since the last reset."""
    return (['%s:%s' % (t, n) for t, n, _ in venue.calls], venue.weight, dict(hl_rate.window()[2]))


def reset(venue):
    venue.calls.clear()
    venue.weight = 0
    with hl_rate._lock:
        hl_rate._events.clear()


async def check_balance(last=None):
    screens = Screens(last)
    checker = balance_checker.BalanceChecker(screens)
    await checker._client()
    reset(fake_hl.VENUE)
    await checker._check_user_balance({'id': UID, 'api_key': 'nk_%d' % UID, 'hl_wallet_address': WALLET})
    return screens


OFF = [None, 'disabled', 'disabled,default']
READS = ['info:user_state', 'info:open_orders', 'info:query_user_abstraction_state', 'info:user_state']
SHOT = ['exchange:update_leverage', 'info:user_state', 'info:all_mids', 'exchange:order', 'exchange:order']
ADA_CALLS = READS + SHOT + ['exchange:order', 'info:user_state']
ADA_WEIGHT = (54, {'trading': 54})
HOLD_CALLS = READS + ['info:meta_and_asset_ctxs'] + SHOT + ['info:user_state']
HOLD_WEIGHT = (73, {'trading': 73})


def off(monkeypatch, raw):
    if raw is not None:
        monkeypatch.setenv(MODES, raw)


@pytest.mark.parametrize('raw', OFF)
async def test_off_an_ada_entry_reads_as_before(raw, db, venue, creds, notes, fast_sleep, monkeypatch):
    off(monkeypatch, raw)
    loop, user, signal = htl.HostedTradingLoop(FakePool(db)), make_user(db, creds), make_signal(db)
    reset(venue)
    assert await loop.execute_trade(user, signal) is True
    assert traced(venue) == (ADA_CALLS, *ADA_WEIGHT)


@pytest.mark.parametrize('raw', OFF)
async def test_off_a_hold_entry_reads_as_before(raw, venue, creds, notes, fast_sleep, monkeypatch):
    off(monkeypatch, raw)
    for name, value in (('HOLD_ENABLED', '1'), ('GUARDIAN_MODE', 'enforce'), ('HOLD_USER_ALLOWLIST', '*')):
        monkeypatch.setenv(name, value)
    db = HoldDB()
    make_user(db, creds, UID)
    add_bnb(venue, 600.0)
    offer(db, UID, 'a' * 32, int(time.time() * 1000), 600.0, 540.0, 0.02, 1.0)
    loop = htl.HostedTradingLoop(FakePool(db))
    reset(venue)
    await loop.poll_and_execute()
    await asyncio.gather(*[task for task, _ in loop._hold_running.values()])
    await asyncio.gather(*list(order_utils._BACKGROUND_TASKS))
    assert traced(venue) == (HOLD_CALLS, *HOLD_WEIGHT)


@pytest.mark.parametrize('raw', OFF)
async def test_off_the_hourly_check_reads_as_before(raw, venue, monkeypatch):
    off(monkeypatch, raw)
    venue.acct(WALLET)['equity'] = 100.0
    screens = await check_balance(last=1000.0)             # halved: unified-on would read the mode here
    assert traced(venue) == (['info:user_state'], 2, {'balance': 2})
    assert [w for w, _ in screens.writes] == ['withdrawal', 'snapshot']


@pytest.mark.parametrize('raw', OFF)
async def test_off_the_portfolio_read_is_as_before(raw, venue, monkeypatch):
    off(monkeypatch, raw)
    venue.acct(WALLET)['equity'] = 1234.5
    reset(venue)
    assert float(await portfolio_api.get_current_hl_balance(WALLET)) == 1234.5
    assert traced(venue) == (['ctor:spot_meta', 'ctor:meta', 'info:user_state'], 42, {})


# ================================================================ unified_balance
def perp(used=0.0, maint=0.0, positions=()):
    return {'marginSummary': {'accountValue': str(used), 'totalMarginUsed': str(used)},
            'crossMaintenanceMarginUsed': str(maint), 'withdrawable': '0.0', 'assetPositions': list(positions)}


def usdc(total, hold, token=0, coin='USDC'):
    return {'coin': coin, 'token': token, 'total': str(total), 'hold': str(hold), 'entryNtl': '0.0'}


def spot(total=1000.0, hold=0.0, after=None, **extra):
    return dict({'balances': [usdc(total, hold)],
                 'tokenToAvailableAfterMaintenance': [[0, str(total if after is None else after)]]}, **extra)


def leg(kind, margin):
    return {'position': {'coin': 'ADA', 'szi': '10', 'leverage': {'type': kind, 'value': 10},
                         'marginUsed': str(margin)}}


@pytest.mark.parametrize('state, reply, equity, free', [
    (perp(0, 0), spot(2696.957947, 0, 2696.957947), 2696.957947, 2696.957947),
    (perp(238.408455, 107.69485), spot(1307.87424, 238.408455, 1200.17939), 1307.87424, 1069.465785)])
def test_real_shapes_are_read(state, reply, equity, free):
    balance = hl_account.unified_balance(state, reply)
    assert (balance.equity, balance.free) == (equity, pytest.approx(free))


def test_a_real_shape_with_another_dex_is_shared():
    with pytest.raises(hl_account.SharedMargin) as e:
        hl_account.unified_balance(perp(78.487968, 19.62229), spot(815.908042, 577.154248, 508.165754))
    assert str(e.value) == 'USDC also backs something else (margin $498.67, maintenance $288.12)'


ODD = {
    'error': {'error': 'Could not parse JSON: x'}, 'none': None, 'text': 'nonsense',
    'no_balances': {'tokenToAvailableAfterMaintenance': []},
    'balances_not_a_list': {'balances': {}, 'tokenToAvailableAfterMaintenance': []},
    'field_missing': {'balances': [usdc(1000, 0)]},
    'field_renamed': {'balances': [usdc(1000, 0)], 'tokenToAvailableAfterMaint': [[0, '1000']]},
    'field_not_a_list': {'balances': [usdc(1000, 0)], 'tokenToAvailableAfterMaintenance': {}},
    'portfolio_margin': spot(portfolioMarginEnabled=True),
    'nan': spot(float('nan')), 'none_total': spot(after=1000, total=None), 'bool_hold': {
        'balances': [dict(usdc(1000, 0), hold=True)], 'tokenToAvailableAfterMaintenance': [[0, '1000']]},
    'negative_hold': spot(hold=-0.005),      # inside the tolerance: only the sign check sees it
    'row_without_pair': {'balances': [usdc(1000, 0)], 'tokenToAvailableAfterMaintenance': []},
    'pair_without_row': {'balances': [], 'tokenToAvailableAfterMaintenance': [[0, '1000']]},
    'two_rows': dict(spot(), balances=[usdc(1000, 0), usdc(1000, 0)]),
    'short_pair': dict(spot(), tokenToAvailableAfterMaintenance=[[0]]),
}


@pytest.mark.parametrize('case', sorted(ODD))
def test_an_odd_spot_reply_is_a_value_error(case):
    with pytest.raises(ValueError) as e:
        hl_account.unified_balance(perp(), ODD[case])
    assert not isinstance(e.value, hl_account.SharedMargin)


@pytest.mark.parametrize('state', [None, {}, {'error': 'x'}, {'marginSummary': {'totalMarginUsed': '0'}},
                                   perp(positions=[{'position': {}}])])
def test_an_odd_perp_state_is_a_value_error(state):
    with pytest.raises(ValueError):
        hl_account.unified_balance(state, spot())


def test_only_token_0_is_usdc():
    reply = {'balances': [usdc(5000, 0, token=7, coin='USDC')], 'tokenToAvailableAfterMaintenance': [[7, '5000']]}
    assert hl_account.unified_balance(perp(), reply) == hl_account.Balance(0.0, 0.0)


def test_a_fill_between_the_reads_is_retried_and_a_price_move_passes():
    with pytest.raises(ValueError) as e:                                 # a stop filled: the perp state is newer
        hl_account.unified_balance(perp(0, 0), spot(1000, 0, 1005))
    assert not isinstance(e.value, hl_account.SharedMargin)
    with pytest.raises(ValueError):
        hl_account.unified_balance(perp(100, 50), spot(1000, 90, 950))
    assert hl_account.unified_balance(perp(100, 50), spot(1000, 101, 949.5)).free == 899     # 1% beside our slot


def test_our_own_isolated_leg_is_not_shared():
    assert hl_account.unified_balance(perp(100, 0, [leg('isolated', 100)]), spot(1000, 100, 900)).free == 900
    with pytest.raises(hl_account.SharedMargin):
        hl_account.unified_balance(perp(100, 0, [leg('cross', 100)]), spot(1000, 100, 900))


@pytest.mark.parametrize('raw, on', [(None, False), ('', False), ('0', False), ('no', False), (' TRUE ', True),
                                     ('1', True), ('yes', True), ('on', True)])
def test_the_hold_switch(raw, on, monkeypatch):
    if raw is not None:
        monkeypatch.setenv('HL_UNIFIED_HOLD', raw)
    assert hl_account.unified_hold_enabled() is on


# ================================================================ entries, unified on
def unified(venue, monkeypatch, usdc_total=1000.0, **keys):
    monkeypatch.setenv(MODES, 'disabled,default,unifiedAccount')
    venue.acct(WALLET).update(mode='unifiedAccount', spot_usdc=usdc_total, **keys)


def entry(db, creds):
    return htl.HostedTradingLoop(FakePool(db)), make_user(db, creds), make_signal(db)


def sizes(venue):
    """(IOC size, leverage) of every entry sent."""
    levs = [a[1] for t, n, a in venue.calls if n == 'update_leverage']
    return [(a[3], lev) for a, lev in zip(iocs(venue), levs)]


@pytest.mark.parametrize('other_coins', [False, True])
async def test_a_unified_account_is_sized_from_its_usdc(other_coins, db, venue, creds, notes, fast_sleep,
                                                        monkeypatch):
    unified(venue, monkeypatch)
    if other_coins:
        venue.acct(WALLET)['spot_perp_state'] = {'balances': [
            usdc(1000, 0), usdc(500, 0, token=150, coin='HYPE'), usdc(900, 0, token=268, coin='USDT0')]}
    loop, user, signal = entry(db, creds)
    assert await loop.execute_trade(user, signal) is True
    assert sizes(venue) == [(400, 5)]                  # 2% of 1000 over 0.05: as a Standard account with 1000
    assert venue.names('info').count('spot_user_state') == 2


async def test_the_same_signal_sizes_a_standard_account_alike(db, venue, creds, notes, fast_sleep):
    venue.acct(WALLET)['equity'] = 1000.0
    loop, user, signal = entry(db, creds)
    assert await loop.execute_trade(user, signal) is True
    assert sizes(venue) == [(400, 5)]


async def test_equity_and_free_beside_an_open_position(db, venue, creds, monkeypatch):
    unified(venue, monkeypatch, margin_used=150.0)
    venue.set_position(WALLET, 'BNB', 2.5, 600.0)
    loop = htl.HostedTradingLoop(FakePool(db))
    _, _, wallet = loop.get_or_create_exchange(make_user(db, creds))
    equity = await loop.get_user_equity(loop.info, wallet, 'unifiedAccount')
    assert (float(equity), equity.free) == (1000.0, pytest.approx(0.95 * 850))
    assert equity.state['assetPositions'][0]['position']['coin'] == 'BNB'
    with pytest.raises(ValueError):
        await loop.get_user_equity(loop.info, wallet, 'portfolioMargin')


@pytest.mark.parametrize('total, entered', [(170.0, False), (1000.0, True)])
async def test_the_two_stop_check_uses_the_unified_balance(total, entered, venue, creds, notes, fast_sleep,
                                                           monkeypatch):
    db = HoldDB()
    unified(venue, monkeypatch, total, margin_used=120.0)
    make_user(db, creds)
    add_bnb(venue, 600.0)
    venue.set_position(WALLET, 'BNB', 2.0, 600.0)
    sl = venue.add_order(WALLET, 'BNB', 'A', 2.0, 540.0, 'Stop Market')
    db.add_position(user_id=UID, symbol='BNB/USDT', hl_coin='BNB', side='BUY', quantity=2.0, kind='hold',
                    entry_order_id='not-used', sl_order_id=str(sl), target_sl=540.0, target_tp=None, status='open')
    loop, user, signal = entry(db, creds)
    signal['risk_pct'] = 0.02 if total > 500 else 0.01
    assert await loop.execute_trade(user, signal) is entered
    assert bool(iocs(venue)) is entered
    assert bool(db.errors('ENTRY_MARGIN_STRESS')) is not entered


FOREIGN = {'dex_position': {'foreign_hold': 200.0, 'foreign_maint': 100.0}, 'dex_order': {'foreign_hold': 200.0},
           'unlisted_hold': {'foreign_hold': 30.0}}


@pytest.mark.parametrize('case', sorted(FOREIGN))
async def test_usdc_that_backs_something_else_refuses_the_entry(case, db, venue, creds, notes, fast_sleep,
                                                                monkeypatch):
    unified(venue, monkeypatch, **FOREIGN[case])
    loop, user, signal = entry(db, creds)
    for _ in range(3):
        assert await loop.execute_trade(user, signal) is False
    assert venue.order_calls() == [] and rows(db) == []
    assert db.deliveries[signal['delivery_id']]['acknowledged'] is True
    assert len(db.errors('ENTRY_SHARED_MARGIN')) == 1 and [t for t, _, _ in notes] == ['ENTRY_SHARED_MARGIN (HL)']


@pytest.mark.parametrize('reply', [TimeoutError('read timed out'), {'balances': []}])
async def test_an_unreadable_unified_balance_is_retried(reply, db, venue, creds, notes, fast_sleep, monkeypatch):
    unified(venue, monkeypatch)
    venue.script('spot_user_state', lambda a: reply, times=1)
    loop, user, signal = entry(db, creds)
    assert await loop.execute_trade(user, signal) is False
    assert venue.order_calls() == [] and db.deliveries[signal['delivery_id']]['acknowledged'] is False
    assert len(notes) == 1 and len(db.errors('ENTRY_BALANCE_UNREADABLE')) == 1
    assert await loop.execute_trade(user, signal) is True
    assert await loop.execute_trade(user, signal) is False and len(iocs(venue)) == 1


SHOT_CHANGES = {
    'usdc_fell': ({'spot_usdc': 400.0}, False, 'ENTRY_RECHECK_SKIPPED'),
    'free_fell': ({'margin_used': 970.0}, False, 'ENTRY_RECHECK_SKIPPED'),
    'turned_standard': ({'mode': 'disabled'}, False, 'ENTRY_RECHECK_SKIPPED'),
    'foreign_margin': ({'foreign_hold': 200.0}, True, 'ENTRY_SHARED_MARGIN'),
}


@pytest.mark.parametrize('case', sorted(SHOT_CHANGES))
async def test_the_shot_reads_the_balance_again(case, db, venue, creds, notes, fast_sleep, monkeypatch):
    change, used_up, code = SHOT_CHANGES[case]
    unified(venue, monkeypatch)
    venue.script('update_leverage', lambda *a: venue.acct(WALLET).update(change) or NotImplemented, times=1)
    loop, user, signal = entry(db, creds)
    assert await loop.execute_trade(user, signal) is False
    assert venue.order_calls() == [] and [r['entry_order_id'] for r in rows(db)] == ['not-entered']
    assert db.deliveries[signal['delivery_id']]['acknowledged'] is used_up
    assert db.errors(code)
    if used_up:
        assert [t for t, _, _ in notes] == ['ENTRY_SHARED_MARGIN (HL)'] and len(db.errors(code)) == 1


def hold_offer(venue, creds, monkeypatch):
    for name, value in (('HOLD_ENABLED', '1'), ('GUARDIAN_MODE', 'enforce'), ('HOLD_USER_ALLOWLIST', '*')):
        monkeypatch.setenv(name, value)
    db = HoldDB()
    make_user(db, creds, UID)
    add_bnb(venue, 600.0)
    return db, offer(db, UID, 'a' * 32, int(time.time() * 1000), 600.0, 540.0, 0.02, 1.0)


async def poll(db):
    loop = htl.HostedTradingLoop(FakePool(db))
    await loop.poll_and_execute()
    await asyncio.gather(*[task for task, _ in loop._hold_running.values()])
    await asyncio.gather(*list(order_utils._BACKGROUND_TASKS))


def bnb_iocs(venue):
    return [a[3] for a in iocs(venue) if a[1] == 'BNB']


async def test_the_hold_is_off_for_unified_accounts_until_switched_on(venue, creds, notes, fast_sleep, monkeypatch):
    unified(venue, monkeypatch)
    db, delivered = hold_offer(venue, creds, monkeypatch)
    signal = make_signal(db)
    await poll(db)
    await poll(db)
    assert bnb_iocs(venue) == [] and len(iocs(venue)) == 1 and db.errors('HOLD_UNIFIED_OFF')
    assert len(db.errors('HOLD_UNIFIED_OFF')) == 1 and delivered['acknowledged'] is True
    assert not any('HOLD_UNIFIED' in t for t, _, _ in notes)
    assert db.deliveries[signal['delivery_id']]['acknowledged'] is True


@pytest.mark.parametrize('mode', ['disabled', 'unifiedAccount'])
async def test_a_switched_on_hold_is_sized_as_in_standard(mode, venue, creds, notes, fast_sleep, monkeypatch):
    unified(venue, monkeypatch, equity=1000.0)
    venue.acct(WALLET)['mode'] = mode
    monkeypatch.setenv('HL_UNIFIED_HOLD', '1')
    db, _ = hold_offer(venue, creds, monkeypatch)
    await poll(db)
    assert bnb_iocs(venue) == [0.333]                  # 2% of 1000 over 600 - 540


@pytest.mark.parametrize('on, text_', [(True, 'unified or standard mode'), (False, 'standard mode')])
async def test_the_refusal_names_the_modes_to_use(on, text_, db, venue, creds, notes, fast_sleep, monkeypatch):
    if on:
        unified(venue, monkeypatch)
    venue.acct(WALLET)['mode'] = 'portfolioMargin'
    loop, user, signal = entry(db, creds)
    assert await loop.execute_trade(user, signal) is False
    assert notes[0][2]['Handling'].endswith('Switch the Hyperliquid account to ' + text_)


# ================================================================ a trade is open, then the mode changes
@pytest.mark.parametrize('mode', ['unifiedAccount', 'portfolioMargin', 'unreadable'])
async def test_protection_of_an_open_trade_never_looks_at_the_mode(mode, venue, creds, notes, fast_sleep, clog,
                                                                   monkeypatch):
    unified(venue, monkeypatch)
    venue.acct(WALLET)['mode'] = mode
    if mode == 'unreadable':
        venue.script('query_user_abstraction_state', lambda a: TimeoutError('read timed out'))
    db = CloseDB()
    g, _ = guardian(db, venue)
    row, sl, tp, _ = arm(db, venue, creds, job_age_s=3600)     # a waiting job: the guardian may still place a stop
    monitor_row(db, row)
    venue.external_cancel(WALLET, sl)
    await tick(g, 'enforce', full=True)
    g._pool.shutdown(wait=False)
    assert [o for o in venue.orders(WALLET, 'ADA') if o['orderType'] == 'Stop Market'], 'the stop was not repaired'
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop.process_close_jobs() == 1 and venue.szi(WALLET, 'ADA') == 0
    monkeypatch.setattr(pm, 'cipher', Fernet(os.environ['CREDENTIALS_ENCRYPTION_KEY'].encode()))
    monitor = pm.PositionMonitor(FakePool(db))

    async def no_scan(user):
        return []
    monkeypatch.setattr(monitor, 'scan_exchange_fills', no_scan)
    await monitor.check_position(monitor_row(db, row))
    assert [t['exit_type'] for t in db.trades] == ['TIME']
    assert not {'spot_user_state', 'query_user_abstraction_state'} & set(venue.names('info'))


# ================================================================ setup texts
BLOCKS_LOG = 'account mode that blocks new trades'


def mode_is(app, mode):
    roles(app)
    app.venue.script('query_user_abstraction_state',
                     lambda a: TimeoutError('read timed out') if mode == 'unreadable' else mode)


@pytest.mark.parametrize('same_wallet, mode, status, text_', [
    (False, 'unifiedAccount', 200, 'MSG_UNIFIED_NOTICE'), (False, 'disabled', 200, None),
    (False, 'portfolioMargin', 400, 'MSG_MODE_U'),
    (True, 'unifiedAccount', 200, 'MSG_UNIFIED_NOTICE'), (True, 'disabled', 200, None),
    (True, 'portfolioMargin', 200, 'MSG_MODE_WARNING_U'), (True, 'unreadable', 200, 'MSG_MODE_UNREAD_U')])
def test_setup_with_unified_on(same_wallet, mode, status, text_, app, cipher, monkeypatch, caplog):
    monkeypatch.setenv(MODES, 'disabled,unifiedAccount')
    add_user(app, **(dict(wallet=MAIN, key=OLD_KEY) if same_wallet else {}))
    mode_is(app, mode)
    r = post_setup(app)
    assert r.status_code == status, r.text
    if status == 200:
        assert r.json().get('warning') == (None if text_ is None else getattr(fe, text_))
        assert stored(app, cipher) == (NEW_KEY, MAIN)
    else:
        assert r.json()['detail'] == getattr(fe, text_) and stored(app, cipher) == (None, None)
    assert (BLOCKS_LOG in caplog.text) is (text_ in ('MSG_MODE_WARNING_U', 'MSG_MODE_UNREAD_U'))


@pytest.mark.parametrize('same_wallet, mode, status, text_', [
    (False, 'unifiedAccount', 400, 'MSG_MODE'), (True, 'unifiedAccount', 200, 'MSG_MODE_WARNING'),
    (True, 'unreadable', 200, 'MSG_MODE_UNREAD')])
def test_setup_with_unified_off_says_what_it_said(same_wallet, mode, status, text_, app, cipher):
    add_user(app, **(dict(wallet=MAIN, key=OLD_KEY) if same_wallet else {}))
    mode_is(app, mode)
    r = post_setup(app)
    assert r.status_code == status, r.text
    assert r.json().get('detail' if status == 400 else 'warning') == getattr(fe, text_)


def test_the_billing_text_follows_the_unified_notice(app, cipher, monkeypatch):
    monkeypatch.setenv('ENTRY_USER_ALLOWLIST', '*')      # the words for open entries
    monkeypatch.setenv(MODES, 'disabled,unifiedAccount')
    monkeypatch.setattr(fm.User, 'refresh_access', lambda self: 'unpaid')
    add_user(app, wallet=MAIN, key=OLD_KEY)
    mode_is(app, 'unifiedAccount')
    assert post_setup(app).json()['warning'] == fe.MSG_UNIFIED_NOTICE + ' ' + fe.MSG_SETUP_UNPAID


# ================================================================ screens, unified on
def written(screens):
    return [(what, args[3] if what != 'snapshot' else args[1]) for what, args in screens.writes]


@pytest.mark.parametrize('total, moved', [(1000.0, []), (1500.0, [('deposit', 500.0)]),
                                          (400.0, [('withdrawal', 600.0)])])
async def test_the_hourly_check_records_the_unified_total(total, moved, venue, monkeypatch):
    unified(venue, monkeypatch, total)
    screens = await check_balance(last=1000.0)
    assert written(screens) == moved + [('snapshot', total)]
    assert traced(venue) == (['info:user_state', 'info:spot_user_state'], 4, {'balance': 4})


@pytest.mark.parametrize('reply', [TimeoutError('read timed out'), {}, {'balances': None},
                                   {'balances': [], 'portfolioMarginEnabled': True},
                                   {'balances': [], 'tokenToAvailableAfterMaintenance': [[0, '5']]}])
async def test_an_unreadable_unified_balance_writes_nothing(reply, venue, monkeypatch):
    unified(venue, monkeypatch)
    venue.script('spot_user_state', lambda a: reply)
    assert (await check_balance(last=1000.0)).writes == []
    assert await portfolio_api.get_current_hl_balance(WALLET) is None


@pytest.mark.parametrize('mode', ['unifiedAccount', TimeoutError('read timed out')])
async def test_a_lost_field_never_books_a_false_withdrawal(mode, venue, monkeypatch):
    unified(venue, monkeypatch)
    venue.script('spot_user_state', lambda a: {'balances': []})          # HL dropped the undocumented field
    venue.script('query_user_abstraction_state', lambda a: mode)
    assert (await check_balance(last=1000.0)).writes == []
    assert traced(venue)[1:] == (24, {'balance': 24})


async def test_a_real_standard_withdrawal_is_still_booked(venue, monkeypatch):
    unified(venue, monkeypatch)
    venue.acct(WALLET).update(mode='disabled', equity=100.0)
    screens = await check_balance(last=1000.0)
    assert written(screens) == [('withdrawal', 900.0), ('snapshot', 100.0)]
    assert venue.weight == 24
    venue.acct(WALLET)['equity'] = 900.0                                   # any drop over $10 reads the mode
    assert written(await check_balance(last=1000.0)) == [('withdrawal', 100.0), ('snapshot', 900.0)]
    assert venue.weight == 24
    venue.acct(WALLET)['equity'] = 995.0
    assert written(await check_balance(last=1000.0)) == [('snapshot', 995.0)]
    assert venue.weight == 4


async def test_a_small_drop_of_a_lost_field_is_not_booked_either(venue, monkeypatch):
    unified(venue, monkeypatch, margin_used=900.0)
    venue.script('spot_user_state', lambda a: {'balances': []})
    assert (await check_balance(last=1000.0)).writes == []                 # 1000 -> 900: not halved


async def test_an_empty_unified_account_reads_zero(venue, monkeypatch):
    unified(venue, monkeypatch)
    venue.script('spot_user_state', lambda a: {'balances': [], 'tokenToAvailableAfterMaintenance': []})
    assert float(await portfolio_api.get_current_hl_balance(WALLET)) == 0.0


async def test_the_portfolio_card_shows_the_unified_total(venue, monkeypatch):
    unified(venue, monkeypatch, 1234.5)
    reset(venue)
    assert float(await portfolio_api.get_current_hl_balance(WALLET)) == 1234.5
    assert traced(venue) == (['ctor:spot_meta', 'ctor:meta', 'info:user_state', 'info:spot_user_state'], 44,
                             {'portfolio': 2})


# ================================================================ tools/check_unified.py
def checked(venue):
    lines = []
    verdict = check_unified.report(fake_hl.Info(), WALLET, out=lines.append)
    return verdict, '\n'.join(lines)


def test_the_check_tool_prints_the_figures_and_only_reads(venue, monkeypatch):
    unified(venue, monkeypatch, margin_used=20.0)
    venue.add_order(WALLET, 'ADA', 'A', 10, 0.45)
    venue.set_position(WALLET, 'ADA', 400, 0.5)
    reset(venue)
    verdict, text_ = checked(venue)
    assert verdict == 'OK'
    for needle in ('unifiedAccount', 'total: 1000.0', 'hold: 20.0', 'after: 1000.0', 'gap_hold: 0.00',
                   'gap_maint: 0.00', 'ADA', 'unrealised profit', 'OK'):
        assert needle in text_, needle
    assert not venue.names('exchange')


@pytest.mark.parametrize('keys, verdict', [({'foreign_hold': 200.0}, 'SHARED'), ({'mode': 'disabled'}, 'UNREADABLE')])
def test_the_check_tool_verdicts(keys, verdict, venue, monkeypatch):
    unified(venue, monkeypatch)
    venue.acct(WALLET).update(keys)
    assert checked(venue)[0] == verdict


def test_the_check_tool_needs_testnet_or_mainnet_said_out_loud(venue, monkeypatch):
    monkeypatch.delenv('ROCKET_TESTNET', raising=False)
    asked = []
    monkeypatch.setattr('builtins.input', lambda *a: asked.append(1) or WALLET)
    with pytest.raises(SystemExit):
        check_unified.main([])
    assert asked == [] and venue.calls == []
    monkeypatch.setenv('ROCKET_TESTNET', '1')
    assert check_unified.main([]) == 0 and venue.ctors


# ================================================================ an empty spot reply
EMPTY = {'balances': [], 'tokenToAvailableAfterMaintenance': []}
IN_USE = {'margin': perp(used=10), 'maintenance': perp(maint=5),
          'position': perp(positions=[{'position': {'coin': 'ADA', 'szi': '-3', 'leverage': {'type': 'cross'}}}])}


@pytest.mark.parametrize('case', sorted(IN_USE))
def test_an_empty_reply_beside_a_used_perp_account_is_unreadable(case, venue):
    with pytest.raises(ValueError):
        hl_account.unified_balance(IN_USE[case], EMPTY)
    venue.script('spot_user_state', lambda a: EMPTY)
    assert hl_account.display_equity(fake_hl.Info(), WALLET, IN_USE[case], 'balance') is None


@pytest.mark.parametrize('state', [None, {}, {'marginSummary': {'totalMarginUsed': '0'}}])
def test_an_empty_reply_needs_a_readable_perp_state(state, venue):
    with pytest.raises(ValueError):
        hl_account.unified_balance(state, EMPTY)
    venue.script('spot_user_state', lambda a: EMPTY)
    assert hl_account.display_equity(fake_hl.Info(), WALLET, state, 'balance') is None


def test_a_closed_position_row_is_not_in_use():
    state = perp(positions=[{'position': {'coin': 'ADA', 'szi': '0.0'}}])
    assert hl_account.unified_balance(state, EMPTY) == hl_account.Balance(0.0, 0.0)


@pytest.mark.parametrize('second, booked', [
    (EMPTY, [('withdrawal', 1000.0), ('snapshot', 0.0)]), (TimeoutError('read timed out'), []), (None, [])])
async def test_the_hourly_check_believes_two_empty_answers_only(second, booked, venue, fast_sleep, monkeypatch):
    unified(venue, monkeypatch)                      # second None: the account is funded again on the second read
    venue.script('spot_user_state', lambda a: EMPTY, times=1)
    if second is not None:
        venue.script('spot_user_state', lambda a: second, times=1)
    screens = await check_balance(last=1000.0)
    assert written(screens) == booked and fast_sleep == [5.0]
    assert traced(venue)[1:] == (8, {'balance': 8})


async def test_an_empty_account_that_was_empty_is_read_once(venue, fast_sleep, monkeypatch):
    unified(venue, monkeypatch, 0.0)
    venue.script('spot_user_state', lambda a: EMPTY)
    assert written(await check_balance(last=5.0)) == [('snapshot', 0.0)] and fast_sleep == []


# ================================================================ USDC on hold: no transaction
@pytest.mark.parametrize('hold, booked', [(0.02, []), (0.01, [('deposit', 500.0)]), (0.0, [('deposit', 500.0)])])
async def test_usdc_on_hold_records_the_snapshot_only(hold, booked, venue, monkeypatch):
    unified(venue, monkeypatch, 1500.0, foreign_hold=hold)
    assert written(await check_balance(last=1000.0)) == booked + [('snapshot', 1500.0)]


# ================================================================ a mistake in the env is visible
@pytest.mark.parametrize('raw, ignored, nobody', [
    (None, [], False), ('', [], False), (' , ', [], False), ('disabled,default', [], False),
    ('disabled,unifiedAccount', [], False), ('Disabled', ['Disabled'], True),
    ('disabled;unifiedAccount', ['disabled;unifiedAccount'], True),
    ('disabled, unifiedaccount', ['unifiedaccount'], False), ('portfolioMargin,"disabled"',
                                                              ['"disabled"', 'portfolioMargin'], True)])
def test_ignored_env_names_are_reported(raw, ignored, nobody, monkeypatch):
    if raw is not None:
        monkeypatch.setenv(MODES, raw)
    assert hl_account.env_problems() == (ignored, nobody)


class Stop(BaseException):
    pass


@pytest.mark.parametrize('raw, loud', [(None, False), ('disabled,default', False), ('disabled;default', True)])
async def test_the_loop_reports_ignored_names_at_start_once(raw, loud, db, venue, notes, monkeypatch, caplog):
    if raw is not None:
        monkeypatch.setenv(MODES, raw)
    loop = htl.HostedTradingLoop(FakePool(db))
    polls = []

    async def poll_once():
        polls.append(1)
        if len(polls) == 3:
            raise Stop
    monkeypatch.setattr(loop, 'poll_and_execute', poll_once)

    async def no_sleep(*a):
        return None
    monkeypatch.setattr(asyncio, 'sleep', no_sleep)
    with pytest.raises(Stop):
        await loop.run()
    mails = [n for n in notes if 'HL_MODE_ENV_IGNORED' in n[0]]
    assert len(db.errors('HL_MODE_ENV_IGNORED')) == len(mails) == (1 if loud else 0)
    errors = [r for r in caplog.records if 'HL_MODE_ENV_IGNORED' in r.getMessage()]
    assert [r.levelname for r in errors] == (['ERROR'] if loud else [])
    if loud:
        assert 'disabled;default' in mails[0][2]['Handling'] and 'Nobody' in mails[0][2]['Handling']


async def test_the_refusal_names_the_ignored_values(db, venue, creds, notes, fast_sleep, monkeypatch):
    monkeypatch.setenv(MODES, 'disabled,Unified')
    venue.acct(WALLET)['mode'] = 'unifiedAccount'
    loop, user, signal = entry(db, creds)
    assert await loop.execute_trade(user, signal) is False
    why = notes[0][2]['Handling']
    assert "ignored in HL_ACCOUNT_MODES_ACCEPTED: 'Unified'" in why and why.endswith('account to standard mode')


def test_the_chaos_run_names_its_account_and_mode(venue):
    venue.acct(WALLET)['mode'] = 'unifiedAccount'
    mode = chaos_follower.account_mode(fake_hl.Info(), WALLET)
    assert chaos_follower.account_line(WALLET, mode) == 'chaos account 0x0000...0007, account mode unifiedAccount'
    venue.script('query_user_abstraction_state', lambda a: TimeoutError('read timed out'))
    assert chaos_follower.account_mode(fake_hl.Info(), WALLET) == 'unreadable'


@pytest.mark.parametrize('mode', ['disabled', 'default', 'portfolioMargin', 'dexAbstraction', 'brandNew'])
async def test_any_other_mode_books_a_drop_as_before(mode, venue, monkeypatch):
    unified(venue, monkeypatch)
    venue.script('spot_user_state', lambda a: {'balances': []})
    venue.script('query_user_abstraction_state', lambda a: mode)
    assert written(await check_balance(last=1000.0))[0] == ('withdrawal', 1000.0)


@pytest.mark.parametrize('expected, refused', [('disabled', True), ('unifiedAccount', False), (None, False)])
def test_the_chaos_run_refuses_another_mode_before_any_order(expected, refused, venue, monkeypatch, tmp_path):
    for name in ('USE_TESTNET', 'GUARDIAN_MODE', 'ENTRY_USER_ALLOWLIST', 'HOLD_USER_ALLOWLIST', 'HOLD_ENABLED',
                 'CREDENTIALS_ENCRYPTION_KEY'):
        monkeypatch.setenv(name, '')                       # the run sets them: put back afterwards
    monkeypatch.setenv('CHAOS_HL_TESTNET_PRIVATE_KEY', '0x' + '1' * 64)
    monkeypatch.setenv('CHAOS_HL_TESTNET_ACCOUNT', WALLET)
    for module in (order_utils, htl, pg):
        monkeypatch.setattr(module, 'notify_admin', module.notify_admin)
    for module in (htl, pg):
        monkeypatch.setattr(module, 'USE_TESTNET', True)
    venue.acct(WALLET)['mode'] = 'unifiedAccount'
    args = types.SimpleNamespace(cases=[], coin='ADA', expect_mode=expected)
    if refused:
        with pytest.raises(SystemExit):
            asyncio.run(chaos_follower.campaign(args, str(tmp_path / 'out')))
        assert not (tmp_path / 'out').exists()
    else:
        asyncio.run(chaos_follower.campaign(args, str(tmp_path / 'out')))
        summary = json.loads((tmp_path / 'out' / 'summary.json').read_text(encoding='utf-8'))
        assert summary['mode'] == 'unifiedAccount' and summary['PASS'] is False
    assert venue.names('exchange') == []


def test_the_chaos_option_reaches_the_run(monkeypatch):
    seen = []

    async def campaign(args, out_dir):
        seen.append(args.expect_mode)
        return []
    monkeypatch.setattr(chaos_follower, 'campaign', campaign)
    monkeypatch.setattr(chaos_follower, 'allow_only_testnet_sockets', lambda: None)
    monkeypatch.setattr(chaos_follower.os, 'chdir', lambda d: None)
    monkeypatch.setattr(chaos_follower, 'check_interlocks', lambda args: None)
    chaos_follower.main(['--expect-mode', 'unifiedAccount'])
    assert seen == ['unifiedAccount']
