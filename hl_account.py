"""
hl_account - which Hyperliquid accounts and keys we accept (parity spec 2026-12-22, 1.6 and 1.11)
==================================================================================================
No web framework and no database: setup and the trading loop share these rules. Every read is synchronous (call it
from a thread), charges hl_rate itself and answers None when Hyperliquid cannot be read or answers an unknown shape.
None is never "yes": the caller retries later.
"""
import logging
import math
import os
from dataclasses import dataclass
from typing import NamedTuple, Optional

import hl_rate

logger = logging.getLogger('HL_ACCOUNT')

MODES_ENV = 'HL_ACCOUNT_MODES_ACCEPTED'
DEFAULT_MODES = frozenset({'disabled'})   # 'default' is added by the owner once testnet proves it (ATTACK 5)
PERP_MODES = frozenset({'disabled', 'default'})      # money in clearinghouseState
UNIFIED = 'unifiedAccount'                           # money in spotClearinghouseState
SUPPORTED_MODES = PERP_MODES | {UNIFIED}             # every mode the code can read: an env name outside it is ignored
UNIFIED_HOLD_ENV = 'HL_UNIFIED_HOLD'
ROLES = ('missing', 'user', 'agent', 'vault', 'subAccount')
W_USER_ROLE = 60
W_USER_ABSTRACTION = 20
W_SPOT_STATE = 2


class SharedMargin(ValueError):
    """The USDC also backs something that is not ours."""


@dataclass(frozen=True)
class Balance:
    equity: float
    free: float                                      # before ENTRY_MARGIN_USE


def _named_modes():
    return frozenset(m.strip() for m in (os.getenv(MODES_ENV) or '').split(',') if m.strip())


def env_problems():
    """(ignored names, nobody is accepted): what MODES_ENV names that the code cannot read (wrong case or
    separators included), and whether that leaves no accepted mode."""
    return sorted(_named_modes() - SUPPORTED_MODES), not accepted_modes()


def accepted_modes():
    """userAbstraction values we trade on: comma-separated env; nothing named = 'disabled' only. A name nobody
    implemented is dropped, so the answer may be empty: then nobody is accepted."""
    named = _named_modes()
    return named & SUPPORTED_MODES if named else DEFAULT_MODES


def mode_accepted(mode):
    return mode in accepted_modes()


def unified_enabled():
    return UNIFIED in accepted_modes()


def unified_hold_enabled():
    return (os.getenv(UNIFIED_HOLD_ENV) or '').strip().lower() in ('1', 'true', 'yes', 'on')


def _num(value):
    if isinstance(value, bool):
        raise ValueError('a bool is not an amount')
    number = float(value)
    if not math.isfinite(number):
        raise ValueError('non-finite amount')
    return number


def _usdc(spot):
    """(balance rows, maintenance pairs) of token 0 = USDC. Never matched by coin name."""
    balances, pairs = spot['balances'], spot['tokenToAvailableAfterMaintenance']
    if not isinstance(balances, list) or not isinstance(pairs, list):
        raise ValueError('balances or tokenToAvailableAfterMaintenance is not a list')
    if any(not isinstance(p, (list, tuple)) or len(p) != 2 for p in pairs):
        raise ValueError('a maintenance pair has an unknown shape')

    def is_usdc(token):
        return type(token) is int and token == 0

    return [b for b in balances if is_usdc(b['token'])], [p for p in pairs if is_usdc(p[0])]


def _in_use(state):
    """True when the perp state holds margin or a position. Raises when it cannot be read."""
    used = _num(state['marginSummary']['totalMarginUsed'])
    maint = _num(state['crossMaintenanceMarginUsed'])
    sizes = [_num(entry['position']['szi']) for entry in state['assetPositions']]
    return bool(used or maint or any(sizes))


def unified_balance(state, spot):
    """Balance of a unified account from its user_state and spot_user_state, both just read. SharedMargin when the
    USDC backs more than the first perp dex's positions; ValueError for anything unreadable. The perp money fields
    are never added: they are only the slice locked on that dex."""
    try:
        if not isinstance(spot, dict):
            raise ValueError('the spot state is not an object')
        if spot.get('portfolioMarginEnabled'):
            raise ValueError('portfolio margin is on')
        rows, pairs = _usdc(spot)
        if not rows and not pairs:
            if _in_use(state):
                raise ValueError('an empty spot reply beside margin or a position')
            return Balance(0.0, 0.0)
        if len(rows) != 1 or len(pairs) != 1:
            raise ValueError('not exactly one USDC row and one USDC pair')
        total, hold, after = _num(rows[0]['total']), _num(rows[0]['hold']), _num(pairs[0][1])
        if hold < 0:
            raise ValueError('negative hold')
        used = _num(state['marginSummary']['totalMarginUsed'])
        maint = _num(state['crossMaintenanceMarginUsed'])
        for entry in state['assetPositions']:
            if entry['position']['leverage']['type'] == 'isolated':
                maint += _num(entry['position']['marginUsed'])
    except (KeyError, TypeError, AttributeError, IndexError, OverflowError) as e:
        raise ValueError(f'unreadable balance ({type(e).__name__}: {str(e)[:80]})') from None

    def tol(x):
        return max(0.01, 0.02 * x)         # prices move between the two reads

    gap_maint, gap_hold = total - after - maint, hold - used
    if gap_maint < -tol(maint) or gap_hold < -tol(used):
        raise ValueError('the two balance reads do not agree yet')
    if gap_maint > tol(maint) or gap_hold > tol(used):
        raise SharedMargin(f'USDC also backs something else (margin ${gap_hold:.2f}, maintenance ${gap_maint:.2f})')
    return Balance(total, total - hold)


class Display(NamedTuple):
    equity: float
    basis: str                  # 'perp' (accountValue) | 'unified' (the USDC total)
    hold: float = 0.0           # unified: USDC on hold
    empty: bool = False         # unified: the reply names no USDC at all


def display_equity(info, address, state, source) -> Optional[Display]:
    """What a screen or the hourly check shows, or None (unreadable). Blocking, never raises.
    Other use of the USDC does not matter here: SharedMargin is an entry rule."""
    spot = _read(info.spot_user_state, address, W_SPOT_STATE, source)
    try:
        if not isinstance(spot, dict) or not isinstance(spot.get('balances'), list) \
                or spot.get('portfolioMarginEnabled'):
            return None
        if 'tokenToAvailableAfterMaintenance' not in spot:
            return Display(_num(state['marginSummary']['accountValue']), 'perp')
        rows, pairs = _usdc(spot)
        if not rows and not pairs:
            return None if _in_use(state) else Display(0.0, 'unified', empty=True)
        if len(rows) != 1 or len(pairs) != 1:
            return None
        return Display(_num(rows[0]['total']), 'unified', _num(rows[0]['hold']))
    except Exception as e:
        logger.warning('Unreadable unified balance: %s', type(e).__name__)
        return None


def _read(call, address, weight, source):
    try:
        hl_rate.charge(weight, source)
        return call(address)
    except Exception as e:
        logger.warning('Hyperliquid account read failed: %s', type(e).__name__)
        return None


def read_account_mode(info, address, source='setup'):
    """The wallet's userAbstraction string, or None (unreadable)."""
    mode = _read(info.query_user_abstraction_state, address, W_USER_ABSTRACTION, source)
    return mode if isinstance(mode, str) and mode else None


def read_role(info, address, source='setup'):
    """The userRole answer (a dict whose 'role' is one of ROLES), or None (unreadable)."""
    reply = _read(info.user_role, address, W_USER_ROLE, source)
    if not isinstance(reply, dict) or reply.get('role') not in ROLES:
        return None
    return reply


def may_trade_for(info, main_address, derived_address, source='setup'):
    """True: the key behind `derived_address` is the main wallet's own key or an approved agent of it.
    False: proven it is not. None: unreadable."""
    main = main_address.lower()
    if derived_address.lower() == main:
        return True
    reply = read_role(info, derived_address, source)
    if reply is None:
        return None
    if reply['role'] != 'agent':
        return False
    data = reply.get('data')
    user = data.get('user') if isinstance(data, dict) else None
    if not isinstance(user, str) or not user:
        return None
    return user.lower() == main
