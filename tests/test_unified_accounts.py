"""
Hyperliquid unified accounts (spec 2026-12-23): off = as now; a mode nobody implemented is never accepted; in a
unified account the money is read from spotClearinghouseState; USDC that also backs something else refuses the entry.
"""
import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_pool import FakeDB, FakePool
from tests.test_entry_kill_recovery import make_signal, make_user, rows

import hl_account
import hosted_trading_loop as htl

MODES = 'HL_ACCOUNT_MODES_ACCEPTED'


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
