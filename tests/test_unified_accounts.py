"""
Hyperliquid unified accounts (spec 2026-12-23): off = as now; a mode nobody implemented is never accepted; in a
unified account the money is read from spotClearinghouseState; USDC that also backs something else refuses the entry.
"""
import asyncio
import sys
import time
import types

import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_hold import HoldDB, add_bnb, offer
from tests.fakes.fake_pool import FakeDB, FakePool
from tests.test_entry_kill_recovery import make_signal, make_user, rows, wallet_of

import hl_account
import hl_rate
import hosted_trading_loop as htl
import order_utils

try:
    import asyncpg  # noqa: F401
except ModuleNotFoundError:        # the gate venv has none; the modules below only need the name at import
    sys.modules['asyncpg'] = types.ModuleType('asyncpg')
    sys.modules['asyncpg'].Pool = object

import balance_checker
import portfolio_api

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
    import follower_endpoints as fe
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
