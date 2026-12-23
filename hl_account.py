"""
hl_account - which Hyperliquid accounts and keys we accept (parity spec 2026-12-22, 1.6 and 1.11)
==================================================================================================
No web framework and no database: setup and the trading loop share these rules. Every read is synchronous (call it
from a thread), charges hl_rate itself and answers None when Hyperliquid cannot be read or answers an unknown shape.
None is never "yes": the caller retries later.
"""
import logging
import os

import hl_rate

logger = logging.getLogger('HL_ACCOUNT')

MODES_ENV = 'HL_ACCOUNT_MODES_ACCEPTED'
DEFAULT_MODES = frozenset({'disabled'})   # 'default' is added by the owner once testnet proves it (ATTACK 5)
PERP_MODES = frozenset({'disabled', 'default'})      # money in clearinghouseState
SUPPORTED_MODES = PERP_MODES                         # every mode the code can read: an env name outside it is ignored
ROLES = ('missing', 'user', 'agent', 'vault', 'subAccount')
W_USER_ROLE = 60
W_USER_ABSTRACTION = 20


def accepted_modes():
    """userAbstraction values we trade on: comma-separated env; nothing named = 'disabled' only. A name nobody
    implemented is dropped, so the answer may be empty: then nobody is accepted."""
    named = frozenset(m.strip() for m in (os.getenv(MODES_ENV) or '').split(',') if m.strip())
    return named & SUPPORTED_MODES if named else DEFAULT_MODES


def mode_accepted(mode):
    return mode in accepted_modes()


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
