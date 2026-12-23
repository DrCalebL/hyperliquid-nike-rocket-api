"""
Nike Rocket - Hosted Trading Loop (Hyperliquid) v1.0
==================================================================================
Background task that polls for signals and executes trades for ALL active users.
Runs on Railway as part of main.py startup.

Hyperliquid SDK trading loop.
- Polls for latest signal ONCE per cycle (batched, not per-user)
- Checks which users haven't acknowledged the signal
- Decrypts user HL private key from database
- Calculates position size (2-3% risk formula)
- Executes 3-order bracket (Entry IOC + TP trigger + SL trigger) WITH RETRY LOGIC
- ORDER RETRY: 3 attempts with exponential backoff (1s -> 2s -> 4s)
- Logs all activity for admin dashboard
- ENFORCES 30-DAY BILLING: Skips users with overdue invoices
- ERROR LOGGING: All errors logged to error_logs table

- Uses hyperliquid SDK instead of CCXT
- Symbol: "ADA/USDT" → "ADA" (simple strip)
- Balance: info.user_state(wallet) → marginSummary.accountValue
- Orders: exchange.order() with IOC/trigger params
- Leverage: exchange.update_leverage()
- Credentials: private key + wallet address (not API key + secret)
- Anti-abuse: wallet address IS the fingerprint

SCALED FOR 5000+ USERS:
- Random shuffle for fair execution order
- Parallel batch execution (25 users per batch)
- 50ms stagger delay between batches

Author: Nike Rocket Team
"""

import asyncio
import functools
import inspect
import logging
import math
import json
import random
import os
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_DOWN
from typing import Optional, Dict, List

from hyperliquid.info import Info
from hyperliquid.exchange import Exchange
from hyperliquid.utils import constants
from eth_account import Account
from cryptography.fernet import Fernet, InvalidToken

import bracket_guard as bg
import close_guard
import config
import follower_guard
import hl_account
import hl_hold_size
import hl_orders
import hold_guard
import hl_rate
import order_utils as ou
from order_utils import (
    place_tp_order_with_retry,
    place_sl_order_with_retry,
    cancel_order_verified,
    cancel_superseded,
    sdk_call,
    first_status,
    notify_admin,
    notify_entry_failed,
    notify_bracket_incomplete,
    notify_signal_invalid,
    notify_signal_invalid_values,
    notify_critical_error,
    notify_database_error
)

# Logging setup
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger('HOSTED_TRADING')


async def log_error_to_db(pool, api_key: str, error_type: str, error_message: str, context: Optional[Dict] = None):
    """Log error to error_logs table for admin dashboard visibility. Never raises, and never waits longer than
    DB_STEP_TIMEOUT_S: a database that hangs must not hang an entry after its order."""
    async def write():
        async with pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO error_logs (api_key, error_type, error_message, context, created_at) 
                   VALUES ($1, $2, $3, $4, NOW())""",
                api_key[:20] + "..." if api_key and len(api_key) > 20 else api_key,
                error_type,
                error_message[:500] if error_message else None,
                json.dumps(context) if context else None
            )
    try:
        await _bounded(write())
    except Exception as e:
        logger.error(f"Failed to log error to DB: {e}")


# ==================== CONFIGURATION ====================

DEFAULT_RISK_PERCENTAGE = 0.02  # 2% default, signal can override
POLL_INTERVAL_SECONDS = 10
SLIPPAGE_BPS = int(os.getenv("SLIPPAGE_BPS", "50"))  # 50 basis points = 0.5%
USE_TESTNET = os.getenv("USE_TESTNET", "false").lower() == "true"
GUARDIAN_MODES = ('off', 'shadow', 'enforce')    # HL follower GUARDIAN_MODE values (follower_guard.guardian_mode)
CLOSE_LADDER = (0.02, 0.05, 0.10)                 # C41: reduce-only IOC slippage ladder, fresh all_mids each attempt

# ==================== ENTRY PRE-ROW (an entry survives a process kill at any line) ====================
PENDING_ENTRY_ID = 'pending-entry'   # pre-row: the IOC may or may not have been sent / filled
NOT_ENTERED_ID = 'not-entered'       # ended pre-row: this process KNOWS nothing was entered; never blocks a retry
ENTRY_START_MAX_S = 120.0            # the IOC must start well inside the guardian's 180 s acknowledgment window
ENTRY_LOCK_CLASS = 72145             # pg advisory-lock namespace: one pre-row decision per user at a time
DB_STEP_TIMEOUT_S = 20.0             # claim, dedup and pre-row: a hung database must not hold every customer's entry
WAIT_ALARM_KEEP_S = 3600.0           # ENTRY_WAITING_FOR_ROW once per delivery; longer than the 15 min signal age
SDK_ALARM_EVERY_S = 3600.0           # HL_SDK_FEATURE_MISSING repeats hourly while the SDK stays incomplete
_mono = time.monotonic               # tests patch htl._mono

# Guardian sales whose effect on close_fill_qty is not known yet: {row_id: [held until (_mono), the close_fill_qty
# still to be written or None]}. While a row is here neither the guardian nor a CLOSE job sells for it (in memory:
# one process; a restart forgets it). The guardian writes and retries; both read.
SALE_HOLD_S = hl_orders.EXPIRES_IN_MS / 1000 + 60.0
unproven_sales = {}


def hold_sale(row_id, unwritten=None):
    """An unproven rung (nothing to write), or a sale whose close_fill_qty write failed."""
    before = unproven_sales.get(row_id, [0.0, None])
    unproven_sales[row_id] = [_mono() + SALE_HOLD_S, before[1] if unwritten is None else unwritten]


def sale_held(row_id) -> bool:
    entry = unproven_sales.get(row_id)
    if entry is None:
        return False
    if entry[1] is None and _mono() >= entry[0]:
        del unproven_sales[row_id]
        return False
    return True
HL_TIMEOUT_S = 10                    # per connect / read gap of one Hyperliquid request (not a total)
ENTRY_MAX_ATTEMPTS = 3               # only a REJECTED entry is sent again, each with the next cloid sequence
ENTRY_UNKNOWN_MAX_POLLS = 26         # an UNKNOWN entry is asked about once a second until expiry + 10 s
CLOSE_SEND_MAX_MS = 60_000           # a close rung not sent this soon after its cloid was made is never sent
CLOSE_BACKOFF_FIRST_S = 30           # unreadable exit fills: 30, 60, 120 ... CLOSE_BACKOFF_MAX_S per close job
CLOSE_BACKOFF_MAX_S = 600
ENTRY_PACED_ALARM_AFTER_S = 180.0    # entries held back by the weight ceiling this long are alarmed ...
ENTRY_PACED_ALARM_EVERY_S = 3600.0   # ... at most this often
ENTRY_PACED_GAP_S = 60.0             # no pause seen for this long = a new stretch (the poll is every 10 s)
START_RETRY_FIRST_S = 10             # start-up retries: 10, 20, 40 ... START_RETRY_MAX_S, for ever
START_RETRY_MAX_S = 300
START_ALARM_EVERY_S = 3600.0
DB_BACKOFF_MAX_S = 300
DB_OUTAGE_MAIL_S = 300.0             # one mail once the database has been unreachable this long
META_RELOAD_S = 3600.0               # asset metadata is read again hourly, and when a coin is missing
META_RETRY_S = 30.0                  # ... at most this often while it cannot be read
_meta_clock = time.monotonic         # tests patch htl._meta_clock


# ==================== ENTRY RULES (parity 1.6). Entries only: never CLOSE jobs, guardian or monitor ====================
T1_SYMBOL = 'ADA/USDT'
ALLOWLIST_ENV = 'ENTRY_USER_ALLOWLIST'   # ids / e-mails, '*' = everyone; unset or blank = NOBODY
ENTRY_MIN_KEY_DAYS = 8                   # an expired key can sign neither the CLOSE nor a stop repair
ENTRY_MARGIN_USE = 0.95
ENTRY_WEIGHT_CEILING = 1000              # no claim while the 60 s HL weight + the reserve would pass this
ENTRY_WEIGHT_RESERVE = 40
ENTRY_RETRY_BACKOFF_S = 60.0             # a delivery whose reads failed twice waits this long between tries


# ==================== THE TWO ENTRY KINDS (wave 3): one pipeline, one plan each ====================
HOLD_SYMBOL = 'BNB/USDT'
HOLD_COIN = 'BNB'
HOLD_ALLOWLIST_ENV = 'HOLD_USER_ALLOWLIST'   # a hold needs this list AND ENTRY_USER_ALLOWLIST
HOLD_MIN_STOP_DISTANCE = 1.01                # no hold at or below stop x this
HOLD_ALARM_EVERY_S = 3600.0                  # HOLD_NOT_EFFECTIVE / HOLD_POLL_ERROR
HOLD_POLL_TIMEOUT_S = 5.0                    # the hold poll's pending read and metadata reload: the next CLOSE waits


@dataclass(frozen=True)
class EntryPlan:
    kind: str                    # 't1' (ADA bracket) | 'hold' (BNB, stop only)
    symbol: str
    has_tp: bool
    min_key_days: int
    weight_reserve: int


T1_PLAN = EntryPlan('t1', T1_SYMBOL, True, ENTRY_MIN_KEY_DAYS, ENTRY_WEIGHT_RESERVE)
HOLD_PLAN = EntryPlan('hold', HOLD_SYMBOL, False, 30, 240)   # the higher reserve leaves HL weight for ADA
HOLD_CONCURRENCY = 4         # hold customers at a time: a stuck one holds one place, the others go on
HOLD_STUCK_S = 600.0         # a place taken this long is alarmed (never cancelled: an order may be out)


class ReadFailed(str):
    """Why a read before any order failed: the delivery is released, never used up."""


class _Equity(float):
    """accountValue, carrying the margin a new trade may use and the user_state it was read from."""
    free = 0.0
    state = None


class OpenOrders(str):
    """Dedup refused the entry because orders rest on the account."""


class CredentialError(ValueError):
    """The customer's stored key is missing or cannot be decrypted. Nothing else: an outage is not one."""


class KeyMissing(CredentialError):
    """No key is stored at all. The only credential fault that ends a CLOSE job: one that cannot be decrypted may
    be our own wrong service key, which would hit every customer at once."""


_DB_OUTAGE_NAMES = frozenset({'PostgresConnectionError', 'CannotConnectNowError', 'ConnectionDoesNotExistError',
                              'TooManyConnectionsError', 'InterfaceError'})


def is_db_outage(error) -> bool:
    """The database cannot be reached (asyncpg's classes by name: this module does not import it)."""
    return (isinstance(error, (OSError, TimeoutError, asyncio.TimeoutError))
            or any(c.__name__ in _DB_OUTAGE_NAMES for c in type(error).__mro__))

SQL_ACK_DELIVERY = (
    "/* hle:ack */ UPDATE signal_deliveries SET acknowledged = true, acknowledged_at = NOW(), executed = true, "
    "executed_at = NOW() WHERE id = $1 AND acknowledged = false "
    "AND EXISTS (SELECT 1 FROM signals s WHERE s.id = signal_deliveries.signal_id "
    "AND s.created_at > NOW() - INTERVAL '15 minutes') "
    "AND NOT EXISTS (SELECT 1 FROM open_positions op WHERE op.user_id = signal_deliveries.user_id "
    "AND op.status = 'needs_recovery') RETURNING id")
# read after a refused claim: is the delivery waiting for the recovery lane, or already claimed / expired?
SQL_WAITING_ROW = (
    "/* hle:waiting_row */ SELECT id, status FROM open_positions WHERE user_id = $1 AND status = 'needs_recovery' "
    "ORDER BY id DESC LIMIT 1")
# a master CLOSE already recorded for this signal's trade (a NULL master_trade_id never joins)
SQL_MASTER_CLOSED = (
    "/* hle:master_closed */ SELECT mc.master_trade_id FROM signals s "
    "JOIN master_closes mc ON mc.master_trade_id = s.master_trade_id WHERE s.id = $1")
# acknowledged_at MUST become NULL, or SQL_BUSY would keep the recovery lane off the row being waited for
SQL_ACK_RELEASE = (
    "/* hle:ack_release */ UPDATE signal_deliveries SET acknowledged = false, acknowledged_at = NULL, "
    "executed = false, executed_at = NULL WHERE id = $1 AND acknowledged = true")
# an orphaned pre-row transaction must not keep the user's advisory lock, nor the next one wait for it without end
SQL_CREDS = "/* hle:creds */ SELECT hl_private_key_encrypted, hl_wallet_address FROM follower_users WHERE id = $1"
SQL_SET_IDLE_TIMEOUT = "/* hle:set_idle */ SET LOCAL idle_in_transaction_session_timeout = '30s'"
SQL_SET_LOCK_TIMEOUT = "/* hle:set_wait */ SET LOCAL lock_timeout = '10s'"
SQL_ENTRY_LOCK = "/* hle:lock */ SELECT pg_advisory_xact_lock(%d, $1)" % ENTRY_LOCK_CLASS
SQL_ENTRY_BLOCKER = (
    "/* hle:blocker */ SELECT id, status, signal_id FROM open_positions WHERE user_id = $1 AND "
    "(status = 'needs_recovery' OR (status = 'open' AND COALESCE(hl_coin, split_part(symbol, '/', 1)) = $3) "
    "OR (signal_id = $2 AND entry_order_id <> 'not-entered')) "
    "ORDER BY (signal_id = $2) DESC NULLS LAST, id DESC LIMIT 1")
SQL_ACK_TOUCH = (
    "/* hle:ack_touch */ UPDATE signal_deliveries SET acknowledged_at = NOW() "
    "WHERE id = $1 AND acknowledged = true RETURNING id")
# opened_at is 1 s OLDER than the acknowledgment stamped in the same transaction: SQL_BUSY (acknowledged_at >
# opened_at, 180 s) then keeps EVERY container's recovery lane off this row while the entry runs.
SQL_PRE_ROW = (
    "/* hle:pre_row */ INSERT INTO open_positions (user_id, signal_id, entry_order_id, symbol, hl_coin, side, "
    "quantity, leverage, entry_fill_price, target_tp, target_sl, opened_at, status, entry_cloids) VALUES "
    "($1, $2, 'pending-entry', $3, $4, $5, $6, $7, $8, $9, $10, NOW() - INTERVAL '1 second', 'needs_recovery', true) "
    "RETURNING id")
SQL_NOT_ENTERED = (
    "/* hle:not_entered */ UPDATE open_positions SET status = 'closed_manual', entry_order_id = 'not-entered' "
    "WHERE id = $1 AND status = 'needs_recovery' AND entry_order_id = 'pending-entry'")
SQL_PROMOTE = (
    "/* hle:promote */ UPDATE open_positions SET status = 'open', entry_order_id = $2, tp_order_id = $3, "
    "sl_order_id = $4, quantity = $5, entry_fill_price = $6, opened_at = $7 "
    "WHERE id = $1 AND status IN ('needs_recovery', 'open') RETURNING id")
# No status guard on purpose: if the lane already ended the row while this process still holds leg ids, the same
# row is reopened, so there is never a second row.
# $2 is the real entry order id, or NULL while none is known: then the row stays 'pending-entry' with its original
# opened_at, so the recovery lane judges it by its entry cloids. With a real id opened_at becomes NOW(): the lane
# skips a user acknowledged after opened_at for 180 s, and this position may be naked.
SQL_RECOVER = (
    "/* hle:recover */ UPDATE open_positions SET status = 'needs_recovery', entry_order_id = COALESCE($2::varchar, "
    "CASE WHEN entry_order_id = 'not-entered' THEN 'pending-entry' ELSE entry_order_id END), "
    "tp_order_id = COALESCE($3, tp_order_id), sl_order_id = COALESCE($4, sl_order_id), quantity = $5, "
    "entry_fill_price = COALESCE($6, entry_fill_price), "
    "opened_at = CASE WHEN $2::varchar IS NULL THEN opened_at ELSE NOW() END WHERE id = $1 RETURNING id")


# what the entry path's own emergency close sold. $2 is absolute, so a retry never adds it twice
SQL_ENTRY_SOLD = ("/* hle:entry_sold */ UPDATE open_positions SET close_fill_qty = "
                  "GREATEST(COALESCE(close_fill_qty, 0), $2) WHERE id = $1")

_ENTRY_SALES = set()     # strong references to the emergency sales: one outlives a cancelled caller


def _entry_sale_done(task):
    _ENTRY_SALES.discard(task)
    if not task.cancelled() and task.exception() is not None:
        logging.getLogger('HOSTED_TRADING').error(f"Emergency sale task raised: {task.exception()!r}")


# ==================== SLOTS: one row of the OTHER kind may stand beside an entry (wave 3) ====================
# one open ADA trade and one open BNB hold may run together on the cross account
OTHER_COIN = {'t1': 'BNB', 'hold': 'ADA'}   # entry kind -> the only coin the other row may be on
SQL_OTHER_SLOT = (
    "/* hle:other_slot */ SELECT id, hl_coin, symbol, side, quantity, close_fill_qty, target_sl, tp_order_id, "
    "sl_order_id FROM open_positions WHERE user_id = $1 AND status = 'open' AND COALESCE(kind, 't1') <> $2")


@dataclass(frozen=True)
class Slot:
    """What an entry may ignore on the account: the other kind's position and its two recorded orders."""
    row_id: int
    coin: str
    side: int                    # 1 long, -1 short
    max_qty: float               # our quantity not yet counted as sold, plus half a lot
    order_ids: frozenset
    stop: Optional[float]


def _foreign_positions(state, slot) -> list:
    """live_positions (strict) minus the slot's: same coin, same side, no bigger than ours."""
    return [(coin, szi) for coin, szi in live_positions(state)
            if not (slot is not None and coin == slot.coin and (szi > 0) == (slot.side > 0)
                    and abs(szi) <= slot.max_qty)]


# ==================== BNB HOLD (wave 3) ====================
# one constant for the poll AND the claim, so an offer the claim refuses is never offered again (no loop)
HOLD_OFFER_LIVE = (
    "s.strategy = 'hold' AND sd.acknowledged = false AND COALESCE(sd.failed, false) = false "
    "AND sd.delivered_at > NOW() - INTERVAL '15 minutes' "
    "AND sd.offer_ms BETWEEN EXTRACT(EPOCH FROM NOW()) * 1000 - 900000 AND EXTRACT(EPOCH FROM NOW()) * 1000 + 300000 "
    "AND NOT EXISTS (SELECT 1 FROM master_closes mc WHERE mc.master_trade_id = s.master_trade_id) "
    "AND NOT EXISTS (SELECT 1 FROM hold_sitouts h WHERE h.user_id = sd.user_id "
    "AND h.master_trade_id = s.master_trade_id) "
    "AND NOT EXISTS (SELECT 1 FROM open_positions op JOIN signals x ON x.id = op.signal_id "
    "WHERE op.user_id = sd.user_id AND x.hold_leader_trade_id = s.hold_leader_trade_id "
    "AND op.entry_order_id <> 'not-entered')")
SQL_PENDING_HOLDS = (
    "/* hle:pending_holds */ SELECT u.id as user_id, u.api_key, u.email, u.hl_private_key_encrypted, "
    "u.hl_wallet_address, u.api_wallet_expires_at, sd.id as delivery_id, s.signal_id, s.action, s.symbol, "
    "s.entry_price, s.stop_loss, s.take_profit, s.leverage, COALESCE(s.risk_pct, 0.02) as risk_pct, sd.offer_ms, "
    "s.strategy, s.master_trade_id, s.hold_r_b, s.hold_n2, sd.delivered_at AS signal_created_at, "
    "(SELECT op.id FROM open_positions op WHERE op.user_id = u.id AND op.status = 'needs_recovery' "
    "ORDER BY op.id DESC LIMIT 1) as waiting_row_id "
    "FROM follower_users u JOIN signal_deliveries sd ON sd.user_id = u.id JOIN signals s ON sd.signal_id = s.id "
    "WHERE u.agent_active = true AND u.credentials_set = true AND u.access_granted = true "
    "AND (u.pending_invoice_id IS NULL OR u.invoice_due_date IS NULL OR u.invoice_due_date > CURRENT_TIMESTAMP) "
    "AND COALESCE(u.hold_enabled, true) = true AND " + HOLD_OFFER_LIVE + " ORDER BY sd.delivered_at")
SQL_ACK_HOLD = (
    "/* hle:ack_hold */ UPDATE signal_deliveries sd SET acknowledged = true, acknowledged_at = NOW(), "
    "executed = true, executed_at = NOW() FROM signals s WHERE sd.id = $1 AND s.id = sd.signal_id AND "
    + HOLD_OFFER_LIVE + " AND NOT EXISTS (SELECT 1 FROM open_positions r WHERE r.user_id = sd.user_id "
    "AND r.status = 'needs_recovery') RETURNING sd.id")
# a hold has no TP: target_tp stays NULL
SQL_PRE_ROW_HOLD = (
    "/* hle:pre_row_hold */ INSERT INTO open_positions (user_id, signal_id, entry_order_id, symbol, hl_coin, "
    "side, quantity, leverage, entry_fill_price, target_tp, target_sl, opened_at, status, entry_cloids, kind) "
    "VALUES ($1, $2, 'pending-entry', $3, $4, $5, $6, $7, $8, NULL, $9, NOW() - INTERVAL '1 second', "
    "'needs_recovery', true, 'hold') RETURNING id")
# what other customers of this offer already took of the volume cap
SQL_HOLD_USED = (
    "/* hle:hold_used */ SELECT COALESCE(SUM(quantity), 0) FROM open_positions WHERE signal_id = $1 "
    "AND kind = 'hold' AND entry_order_id <> 'not-entered' AND opened_at > NOW() - INTERVAL '24 hours'")


def convert_symbol_to_hl(api_symbol: str) -> str:
    """
    Convert API symbol format to Hyperliquid coin format.
    
    "BTC/USDT" → "BTC"
    "ADA/USDT" → "ADA"
    "ADA" → "ADA"
    """
    if '/' in api_symbol:
        return api_symbol.split('/')[0].upper()
    
    # Handle legacy format if accidentally sent
    base = api_symbol.upper()
    base = base.replace('PF_', '').replace('USD', '').replace('USDT', '')
    return base


def floor_to_lot(size: float, sz_decimals: int) -> float:
    """Floor `size` to the lot grid (sz_decimals) on the float's shortest decimal repr (QC correctness-followers-5):
    math.floor(0.29 * 100) / 100 == 0.28 in binary floats, which bracketed an exact fill one lot short."""
    return float(Decimal(repr(float(size))).quantize(Decimal(1).scaleb(-int(sz_decimals)), rounding=ROUND_DOWN))


def coin_entries(state) -> list:
    """[(coin, signed size, or None when unreadable)] of an HL user_state. ValueError on an unrecognised shape, also
    of one entry whose coin cannot be read: it may be the position we ask about, so it must never read as flat."""
    try:
        entries = state['assetPositions']
        if not isinstance(entries, list):
            raise TypeError
        found = []
        for p in entries:
            position = p['position']
            coin = position['coin']
            if not isinstance(coin, str) or not coin:
                raise TypeError
            try:
                size = float(position['szi'])
            except (KeyError, TypeError, ValueError):
                size = math.nan
            found.append((coin, size if math.isfinite(size) else None))
    except (KeyError, TypeError, AttributeError):
        raise ValueError(f'unrecognised user_state shape: {str(state)[:120]}') from None
    return found


def live_positions(state) -> list:
    """[(coin, signed size)] of every open position. Strict (entries): ValueError also when any size is unreadable."""
    found = coin_entries(state)
    if any(s is None for _, s in found):
        raise ValueError(f'unrecognised user_state shape: {str(state)[:120]}')
    return [(c, s) for c, s in found if s != 0]


def coin_szi(state, coin: str) -> float:
    """Signed position size of `coin` in an HL user_state (0.0 when flat). ValueError when the reply or `coin`'s own
    size cannot be read; another coin's size does not matter here."""
    sizes = [s for c, s in coin_entries(state) if c == coin]
    if any(s is None for s in sizes):
        raise ValueError(f'unreadable {coin} size: {str(state)[:120]}')
    return next((s for s in sizes if s), 0.0)


def coin_entry_px(state, coin: str) -> Optional[float]:
    """entryPx of the open `coin` position in an HL user_state, or None."""
    try:
        for p in state.get('assetPositions') or []:
            pos = (p or {}).get('position') or {}
            if pos.get('coin') == coin and float(pos.get('szi') or 0) != 0:
                px = float(pos.get('entryPx') or 0)
                return px if px > 0 else None
    except (AttributeError, TypeError, ValueError):
        return None
    return None


def _submit_rung(exchange, coin, is_buy, qty, px, cloid, source):
    """One reduce-only IOC in a thread. None = not sent: a retry trusts the cloid's time to bound its expiry."""
    if ou._wall() * 1000 - hl_orders.parse_cloid(cloid).sequence > CLOSE_SEND_MAX_MS:
        return None
    return hl_orders.submit(exchange, coin, is_buy, qty, px, {"limit": {"tif": "Ioc"}}, True, cloid, clock=ou._wall,
                            source=source)


async def _send_rung(exchange, info, wallet, coin, is_buy, qty, px, source='trading', executor=None,
                     position_id=0):
    """
    One rung of a close ladder under its own client order id. Returns (filled, oid, error): filled is None when the
    outcome could not be proven (the caller stops its ladder), else what this order filled. A close job's
    _FillMeter first commits the cloid and quantity (no commit = no order) and records the proven fill.
    """
    meter = exchange if isinstance(exchange, _FillMeter) else None
    cloid = hl_orders.make_cloid(hl_orders.Leg.CLOSE, meter.position_id if meter else position_id,
                                 hl_orders.next_sequence(ou._wall))
    if meter is not None and not await meter.before_send(cloid, qty):
        return None, None, 'the close order could not be recorded on its job: not sent'
    res = await sdk_call(executor, _submit_rung, exchange, coin, is_buy, qty, px, cloid, source)
    filled, oid, error = None, None, None
    if meter is not None and res is not None:
        meter.sent += 1
    if res is None:
        filled, error = 0.0, 'not sent in time'
    elif res.outcome == hl_orders.Outcome.FILLED and res.filled_sz is not None:
        filled, oid = res.filled_sz, res.oid
    elif res.outcome == hl_orders.Outcome.REJECTED:
        filled, error = 0.0, str(res.response if res.response is not None else res.error)
    else:
        error = res.error or str(res.response)
        found = await ou.settle_order(info, wallet, cloid, res.expires_at_ms, executor=executor, source=source)
        if found.state == hl_orders.State.ABSENT:
            filled = 0.0
        elif found.state == hl_orders.State.KNOWN and found.status != 'open':
            filled, oid = found.filled_sz, found.oid
    if meter is not None:
        if filled is None or not await meter.settle(cloid, filled):
            meter.unresolved = True
            return None, oid, error
    return filled, oid, error


async def hl_close_with_verification(exchange, info, wallet, coin, is_buy_to_close, qty, round_price,
                                     source='trading', executor=None, errors=None, position_id=0, outcome=None):
    """
    C41: reduce-only IOC close ladder (2% / 5% / 10% off a fresh all_mids each attempt, 1 s then 2 s apart).
    Each attempt is its own client order id: an unknown outcome is settled by it (and its real fill counted)
    before the next attempt; one that cannot be settled stops the ladder (parity 1.4). QC money-followers-8: a
    fill for less than the quantity re-reads the position and the ladder continues on the remainder. A final
    user_state re-read with any remaining szi makes the close a failure; a flat re-read after any fill (or after
    an unsettled attempt) is a success. `source` labels the hl_rate charges (charges never wait); `executor` runs
    the SDK calls (the guardian's pool; order_utils.SDK_POOL when None); `errors` (a list) collects each failed
    attempt's answer (the guardian feeds them to _note_mutation_error). A failed close e-mails
    EMERGENCY_CLOSE_FAILED (critical) only for the trading path: the guardian raises its own alarm, deduped hourly
    (QC voice-6). `outcome` (the guardian's {'filled': 0.0, 'unproven': False}) adds up the PROVEN fills of the rungs
    and says when one may have traded unseen. Returns (ok, close_oid).
    """
    ok, close_oid, filled_any, unsettled = False, None, False, False
    for i, slip in enumerate(CLOSE_LADDER):
        if i:
            await asyncio.sleep(i)
        try:
            hl_rate.charge(hl_rate.W_ALL_MIDS, source)
            mids = await sdk_call(executor, info.all_mids)
            mid = float((mids or {}).get(coin) or 0)
            if mid <= 0:
                logger.critical(f"   ❌ EMERGENCY CLOSE attempt {i + 1}: no mid price for {coin}")
                if errors is not None:
                    errors.append(f"no mid price for {coin}")
                continue
            px = round_price(mid * (1 + slip) if is_buy_to_close else mid * (1 - slip))
            try:
                total, oid, error = await _send_rung(exchange, info, wallet, coin, is_buy_to_close, qty, px,
                                                     source=source, executor=executor, position_id=position_id)
            except Exception:
                if outcome is not None:
                    outcome['unproven'] = True
                raise
            if outcome is not None:
                if total is None:
                    outcome['unproven'] = True
                else:
                    outcome['filled'] += total
            if total is None:
                unsettled = True
                logger.critical(f"   ❌ EMERGENCY CLOSE attempt {i + 1} ({slip:.0%}) unresolved: ladder stopped")
                if errors is not None:
                    errors.append(str(error)[:300])
                break
            if total > 0:
                filled_any = True
                close_oid = oid
                if total >= qty - 1e-9:
                    ok = True
                    break
                hl_rate.charge(hl_rate.W_USER_STATE, source)
                state = await sdk_call(executor, info.user_state, wallet)
                left = abs(coin_szi(state, coin))
                logger.critical(f"   ⚠️ EMERGENCY CLOSE attempt {i + 1} ({slip:.0%}) partial: {total} of {qty}, "
                                f"{left} left")
                if left == 0:
                    ok = True
                    break
                qty = min(left, round(qty - total, 8))   # never more than is left of what was asked
                continue
            logger.critical(f"   ❌ EMERGENCY CLOSE attempt {i + 1} ({slip:.0%}) not filled: {str(error)[:200]}")
            if errors is not None:
                errors.append(str(error)[:300])
        except Exception as e:
            logger.critical(f"   ❌ EMERGENCY CLOSE attempt {i + 1} ({slip:.0%}) raised: {e}")
            if errors is not None:
                errors.append(repr(e)[:300])
    try:
        hl_rate.charge(hl_rate.W_USER_STATE, source)
        state = await sdk_call(executor, info.user_state, wallet)
        if coin_szi(state, coin) != 0:
            ok = False
        elif filled_any or unsettled:
            ok = True
    except Exception as e:
        logger.critical(f"   ❌ EMERGENCY CLOSE re-read failed for {coin}: {e}")
        ok = False
    if not ok:
        logger.critical(f"   🚨 EMERGENCY_CLOSE_FAILED {coin}: the position may still be open")
        if source != hl_rate.GUARDIAN_SOURCE:
            await notify_admin(
                title="EMERGENCY_CLOSE_FAILED (HL)",
                details={"Wallet": str(wallet)[:12] + "...", "Coin": coin, "Quantity": qty, "Source": source,
                         "Action Required": "Check the account; needs_recovery rows are retried by the guardian"},
                level="error")
    return ok, close_oid


def _takes(cls, name: str) -> bool:
    """True when cls(...) accepts `name`."""
    try:
        return name in inspect.signature(cls.__init__).parameters
    except (TypeError, ValueError):
        return False


def exchange_ctor_takes_meta(cls=None) -> bool:
    """R3-M3: True when the installed SDK's Exchange(...) accepts meta= and spot_meta= (its constructor then makes
    no request). `cls` defaults to this module's Exchange (tests patch it)."""
    try:
        params = inspect.signature((cls or Exchange).__init__).parameters
    except (TypeError, ValueError):
        return False
    return 'meta' in params and 'spot_meta' in params


# ==================== T1 CLOSE (protocol 2): master time-exit closes ====================
# Spec: massive-rocket-algos docs/superpowers/specs/2026-10-06-t1-live-design.md 19.6-19.8 and 21.
# POST /api/broadcast-close records master_closes + one close_jobs row per matched position; process_close_jobs()
# runs them each loop cycle BEFORE the signal poll. Kill switch CLOSE_JOBS_ENABLED=0 (jobs wait; spec 21:
# a job older than 24 h from created_at expires with an alarm when the switch goes back to 1);
# CLOSE_SKIP_INACTIVE_USERS=1 skips stopped/unpaid/no-access users (default: a CLOSE only removes risk, so it
# reaches every matched row whose credentials decrypt).
CLOSE_VENUE = 'hyperliquid'
CLOSE_SERVICE = 'hyperliquid-nike-rocket-api'
CLOSE_BATCH_SIZE = 25
CLOSE_JOBS_PER_CYCLE = 500
CLOSE_ERROR_LOG_EVERY_S = 3600
SQL_CLOSE_JOBS = (
    "/* t1c:jobs */ SELECT cj.position_id, cj.user_id, cj.master_trade_id, cj.status AS job_status, cj.attempts, "
    "EXTRACT(EPOCH FROM (NOW() - cj.created_at)) AS age_s, mc.side AS payload_side, mc.symbol AS payload_symbol, mc.reason AS payload_reason, "
    "u.api_key, u.email, u.hl_private_key_encrypted, u.hl_wallet_address, u.agent_active, u.access_granted, "
    "u.credentials_set, u.pending_invoice_id, u.invoice_due_date, cj.pending_cloid, cj.pending_qty "
    "FROM close_jobs cj JOIN master_closes mc ON mc.master_trade_id = cj.master_trade_id "
    "JOIN follower_users u ON u.id = cj.user_id WHERE cj.status IN ('pending', 'deferred') "
    "ORDER BY cj.created_at LIMIT %d" % CLOSE_JOBS_PER_CYCLE)
# Once per cycle: an active row of a trade the master already closed that has no job yet (an entry that raced the
# CLOSE: the endpoint could not see its uncommitted pre-row) gets one. Idempotent; a done job never reopens.
SQL_LATE_CLOSE_SWEEP = (
    "/* t1c:sweep */ INSERT INTO close_jobs (position_id, user_id, master_trade_id, status, attempts, created_at, "
    "updated_at) SELECT op.id, op.user_id, mc.master_trade_id, 'pending', 0, NOW(), NOW() FROM open_positions op "
    "JOIN signals s ON op.signal_id = s.id JOIN master_closes mc ON mc.master_trade_id = s.master_trade_id "
    "WHERE op.status IN ('open', 'needs_recovery') ON CONFLICT (position_id) DO NOTHING")
SQL_CLOSE_ROW = ("/* t1c:row */ SELECT id, user_id, signal_id, tp_order_id, sl_order_id, symbol, hl_coin, side, "
                 "quantity, status, exit_hint, close_fill_qty, entry_order_id, opened_at, COALESCE(kind, 't1') AS kind "
                 "FROM open_positions WHERE id = $1")
SQL_CLOSE_JOB_SET = ("/* t1c:job_set */ UPDATE close_jobs SET status = $2, attempts = $3, last_error = $4, "
                     "updated_at = NOW() WHERE position_id = $1 AND status IN ('pending', 'deferred')")
SQL_CLOSE_HINT = ("/* t1c:hint */ UPDATE open_positions SET exit_hint = $2 "
                  "WHERE id = $1 AND status IN ('open', 'needs_recovery')")
SQL_CLOSE_JOB_START = ("/* t1c:job_start */ UPDATE close_jobs SET last_error = NULL, updated_at = NOW() "
                       "WHERE position_id = $1 AND status IN ('pending', 'deferred')")
# ATTACK 1: one close order per job is committed (cloid + qty) BEFORE it is sent; clearing it and adding its fill
# share one transaction, so a fill is counted exactly once
SQL_CLOSE_PENDING_SET = (
    "/* t1c:pending_set */ UPDATE close_jobs SET pending_cloid = $2, pending_qty = $3, updated_at = NOW() "
    "WHERE position_id = $1 AND status IN ('pending', 'deferred') AND pending_cloid IS NULL "
    "AND EXISTS (SELECT 1 FROM open_positions op WHERE op.id = $1 AND COALESCE(op.close_fill_qty, 0) = $4) "
    "RETURNING position_id")
SQL_CLOSE_PENDING_CLEAR = (
    "/* t1c:pending_clear */ UPDATE close_jobs SET pending_cloid = NULL, pending_qty = NULL, updated_at = NOW() "
    "WHERE position_id = $1 AND pending_cloid = $2 RETURNING position_id")
# the CLOSE job's own fills: close_fill_qty (every counted sale) and close_job_fill_qty (the job's alone)
SQL_CLOSE_FILL = ("/* t1c:fill */ UPDATE open_positions SET close_fill_qty = COALESCE(close_fill_qty, 0) + $2, "
                  "close_job_fill_qty = COALESCE(close_job_fill_qty, 0) + $2 WHERE id = $1")
# A hold has no TP and no time limit: the leader's close is its only exit, so an unfinished job is tried again
SQL_CLOSE_REARM = (
    "/* t1c:rearm */ UPDATE close_jobs cj SET status = 'pending', attempts = 0, created_at = NOW(), "
    "updated_at = NOW(), last_error = 're-armed' FROM open_positions op, master_closes mc "
    "WHERE op.id = cj.position_id AND mc.master_trade_id = cj.master_trade_id AND op.kind = 'hold' "
    "AND op.status IN ('open', 'needs_recovery') AND cj.status IN ('failed', 'expired', 'done') "
    "AND cj.updated_at < NOW() - INTERVAL '1 hour' "
    "AND COALESCE(cj.last_error, '') NOT LIKE 'FAIL_S%_MISMATCH%' RETURNING cj.position_id")
SQL_HOLD_CLOSE_LATE = (
    "/* t1c:hold_late */ SELECT op.id, op.user_id, mc.master_trade_id, u.api_key, u.email "
    "FROM open_positions op JOIN signals s ON s.id = op.signal_id "
    "JOIN master_closes mc ON mc.master_trade_id = s.master_trade_id JOIN follower_users u ON u.id = op.user_id "
    "WHERE op.kind = 'hold' AND op.status IN ('open', 'needs_recovery') "
    "AND mc.received_at < NOW() - INTERVAL '1 hour'")
HOLD_LATE_ALARM_EVERY_S = 86400.0
CLOSE_CRITICAL_NOTIFY = frozenset({close_guard.EV_SIDE_MISMATCH, close_guard.EV_JOB_FAILED,
                                   close_guard.EV_JOB_EXPIRED, close_guard.EV_RESIDUAL})


_FLAG_TRUE = ('1', 'true', 'yes', 'on')
_FLAG_FALSE = ('0', 'false', 'no', 'off')


def _close_env_flag(name: str, default: bool) -> bool:
    """A close-path switch: 1/true/yes/on or 0/false/no/off (any case, spaces ignored); anything else = default.
    The same words as the Kraken follower's _env_flag (QC review 4 #7: 'false' must also stop close jobs)."""
    v = (os.getenv(name) or '').strip().lower()
    if v in _FLAG_TRUE:
        return True
    if v in _FLAG_FALSE:
        return False
    return default


def close_flags() -> Dict:
    """The close-path env flags (logged once at the first cycle; their sha is in every close event)."""
    return {'CLOSE_JOBS_ENABLED': _close_env_flag('CLOSE_JOBS_ENABLED', True),
            'CLOSE_SKIP_INACTIVE_USERS': _close_env_flag('CLOSE_SKIP_INACTIVE_USERS', False)}


_CLOSE_LOG = None


def close_event_log():
    """The process-wide section-21 close event log (logs/close_events.jsonl + the 'close_events' logger)."""
    global _CLOSE_LOG
    if _CLOSE_LOG is None:
        _CLOSE_LOG = close_guard.CloseEventLog(venue=CLOSE_VENUE, service=CLOSE_SERVICE, mode='live',
                                               config=close_flags())
    return _CLOSE_LOG


def _is_hold_row(row) -> bool:
    return str(row.get('kind') or 't1').lower() == 'hold'


def _payload_coins(symbol: str) -> set:
    """The coins a CLOSE payload's symbol may mean: a legacy format must not block the CLOSE of its own coin."""
    base = symbol.split('/')[0].upper().replace('PF_', '')
    for quote in ('USDT', 'USDC', 'USD'):
        if base.endswith(quote) and len(base) > len(quote):
            base = base[:-len(quote)]
            break
    return {convert_symbol_to_hl(symbol), base}


def close_user_active(job: Dict) -> bool:
    """The entry path's user filter (agent on, credentials, access, invoice not overdue) on a close job row."""
    if not (job.get('agent_active') and job.get('credentials_set') and job.get('access_granted')):
        return False
    if job.get('pending_invoice_id') is None or job.get('invoice_due_date') is None:
        return True
    due = job['invoice_due_date']
    if getattr(due, 'tzinfo', None) is not None:
        due = due.astimezone(timezone.utc).replace(tzinfo=None)
    return due > datetime.utcnow()


class _FillMeter:
    """The close job's view of its SDK Exchange: every close rung is journalled on the job before it is sent, and
    `filled` adds up only what ITS reduce-only orders filled (never a position delta: an SL that fires between the
    read and the close must keep its SL label). `recorded` is the part already in close_fill_qty; `unresolved`
    means a sent rung is still on the job. (`unknown`: a fill without a size, measured from the position.)"""

    def __init__(self, exchange, db_pool=None, position_id=0, planned=0):
        self._ex = exchange
        # close_fill_qty as the plan saw it: a rung is refused once somebody else's fill was counted
        self._counted = Decimal(str(planned or 0))
        self.sent = 0               # close orders that really went out (only these use up a job's attempts)
        self._db_pool = db_pool
        self.position_id = position_id
        self.filled = 0.0
        self.recorded = 0.0
        self.unknown = False
        self.unresolved = False

    async def before_send(self, cloid: str, qty: float) -> bool:
        """Commit the rung on its job. False = no order may be sent."""
        try:
            async with self._db_pool.acquire() as conn:
                return await conn.fetchval(SQL_CLOSE_PENDING_SET, self.position_id, cloid,
                                           Decimal(repr(float(qty))), self._counted) is not None
        except Exception as e:
            logger.critical(f"   🚨 CLOSE order not recorded for row {self.position_id}: {e}")
            return False

    async def settle(self, cloid: str, filled: float) -> bool:
        """Clear the job's pending order and add its fill in one transaction. False = still pending."""
        try:
            await record_close_fill(self._db_pool, self.position_id, cloid, filled)
        except Exception as e:
            logger.critical(f"   🚨 CLOSE fill record failed for row {self.position_id}: {e}")
            return False
        if filled > 0:
            self._counted += Decimal(repr(float(filled)))
        self.filled += filled
        self.recorded += filled
        return True

    def __getattr__(self, name):
        return getattr(self._ex, name)


async def record_close_fill(db_pool, position_id: int, cloid: str, filled: float):
    """Add a proven fill to close_fill_qty exactly once: only by whoever clears the job's pending cloid."""
    async with db_pool.acquire() as conn:
        async with conn.transaction():
            if await conn.fetchval(SQL_CLOSE_PENDING_CLEAR, position_id, cloid) is None:
                return
            if filled > 0:
                await conn.execute(SQL_CLOSE_FILL, position_id, Decimal(repr(float(filled))))


def _log_abandoned(task):
    """Done-callback of a DB step given up on: swallow and log whatever it ends with."""
    end = 'cancelled' if task.cancelled() else repr(task.exception() or task.result())[:200]
    logging.getLogger('HOSTED_TRADING').warning(f"Abandoned DB step ended: {end}")


async def _bounded(coro, timeout=None):
    """coro under a real bound of `timeout` (DB_STEP_TIMEOUT_S when None). asyncio.wait_for also waits for the cancelled coroutine's
    cleanup, which never returns when a ROLLBACK hangs on a dead connection: this abandons the task instead.
    A frozen event loop (a synchronous HL call) fires the timer with the reply still unread: the task gets a few
    turns to finish before it counts as hung."""
    task = asyncio.ensure_future(coro)
    timeout = DB_STEP_TIMEOUT_S if timeout is None else timeout
    try:
        await asyncio.wait({task}, timeout=timeout)
        for _ in range(5):
            if task.done():
                break
            await asyncio.sleep(0)
    except asyncio.CancelledError:
        task.cancel()
        task.add_done_callback(_log_abandoned)
        raise
    if not task.done():
        task.cancel()
        task.add_done_callback(_log_abandoned)
        raise TimeoutError(f"DB step not done within {timeout:g} s")
    return task.result()


class _EntryHold:
    """One execution's hold on the entry lock: release() frees it at most once, whatever exit is taken."""

    def __init__(self, lock):
        self._lock, self.held = lock, False
        self.token = None          # the in-flight token of this execution, once marked

    async def acquire(self):
        await self._lock.acquire()
        self.held = True

    def release(self):
        if self.held:
            self.held = False
            self._lock.release()


def _ignored_modes_text() -> str:
    """'' for a clean variable, else the values it names that the code does not know."""
    ignored, _ = hl_account.env_problems()
    if not ignored:
        return ''
    return f"; ignored in {hl_account.MODES_ENV}: " + ', '.join(repr(name[:40]) for name in ignored)


class HostedTradingLoop:
    """
    Main hosted trading loop that executes for all users on Hyperliquid.
    """
    
    ENTRY_CONFIRM_TIMEOUT_S = 8.0   # C40.2: without totalSz, poll user_state every 1 s for up to 8 s
    ENTRY_CONFIRM_POLL_S = 1.0
    VERIFY_FLAT_GAP_S = 2.0         # _verified_flat: two symbol-matched user_state reads 2 s apart

    def __init__(self, db_pool):
        self.db_pool = db_pool
        self.active_exchanges = {}  # Cache: {api_key: (info, exchange, wallet_address)}
        self.asset_meta = {}  # Cache: {coin: {szDecimals, ...}}
        self.logger = logging.getLogger('HOSTED_TRADING')
        self._hl_meta = None        # raw meta() dict, passed as Exchange(meta=...) (R3-M3)
        self._hl_spot_meta = None   # spot_meta() dict, passed as Exchange(spot_meta=...)
        self._meta_at = None        # _meta_clock() of the last metadata read that worked
        self._meta_tried = None     # ... and of the last reload an entry asked for
        self._entry_lock = asyncio.Lock()   # one user at a time from the acknowledgment to the IOC
        self._waiting_alarmed = {}          # delivery_id -> _mono() of its ENTRY_WAITING_FOR_ROW alarm
        self._unresolved_alarmed = set()    # close jobs whose pending order was already e-mailed about
        self._client_alarmed = set()        # close jobs whose client failure was already reported
        self._close_alarmed = set()         # (position_id, code) of CLOSE jobs already reported as waiting
        self._close_backoff = {}            # position_id -> (failed fill reads, _mono() of the next one)
        self._paced = {}                    # plan kind -> (since, last seen, last alarm) while paced by weight
        self._exit_owners = {}              # oid -> whose order it was (position_monitor.own_exit's cache)
        self._refused = {}                  # (rule, delivery or signal) -> _mono(): a refusal is reported once
        self._deferred = {}                 # delivery_id -> (failed reads, _mono() of the last one)
        self._pool = ou.SDK_POOL            # every SDK call of the loop: a slow request never blocks the event loop
        self._hold_running = {}             # user_id -> (task, started _mono): the places; no cycle waits for them
        self._hold_started = {}             # user_id -> _mono() of its last start: who waited longest goes first
        self._ada_idle = asyncio.Event()    # clear while an ADA run is active: no hold customer starts then
        self._ada_idle.set()
        self._stopping = False              # the loop was cancelled: no further hold customer starts
        self._hold_alarmed = {}             # code -> _mono() of the last hourly hold alarm
        self._late_alarmed = {}             # position_id -> _mono() of its HOLD_CLOSE_NOT_DONE

        # Initialize HL info client (shared, read-only)
        base_url = constants.TESTNET_API_URL if USE_TESTNET else constants.MAINNET_API_URL
        hl_rate.charge(hl_rate.W_CTOR_UNCACHED, 'trading')   # Info(...) fetches spot_meta + meta
        kwargs = {'timeout': HL_TIMEOUT_S} if _takes(Info, 'timeout') else {}
        self.info = Info(base_url, skip_ws=True, **kwargs)
        self.base_url = base_url

        # Load asset metadata for size/price rounding, and the cached constructor metadata
        self._load_asset_meta()
        self._load_spot_meta()
        self.logger.info(f"HL_SDK ctor_meta={self._cached_ctor_meta()}")
        allowed = hold_guard.parse_allowlist(os.getenv(ALLOWLIST_ENV))
        size = ('everyone' if allowed == hold_guard.ALLOW_ALL else
                0 if allowed is None else len(allowed[0]) + len(allowed[1]))
        self.logger.info(f"{ALLOWLIST_ENV} entries: {size}")

        # an SDK without a needed feature: no new entries; closes, monitor and guardian keep running
        self.sdk_missing = hl_orders.missing_sdk_features(Info, Exchange)
        self._sdk_alarmed_at = None

    async def _report_sdk_missing(self):
        """Critical alarm, at once and then hourly: entries stay off until a complete SDK is deployed."""
        now = _mono()
        if self._sdk_alarmed_at is not None and now - self._sdk_alarmed_at < SDK_ALARM_EVERY_S:
            return
        self._sdk_alarmed_at = now
        message = ("The Hyperliquid SDK lacks " + ", ".join(self.sdk_missing)
                   + ": NO NEW ENTRIES are sent (closes, monitor and guardian keep running)")
        self.logger.critical(f"🚨 HL_SDK_FEATURE_MISSING: {message}")
        await notify_admin(title="HL_SDK_FEATURE_MISSING (HL)",
                           details={"Handling": message, "Action Required": "Deploy the pinned SDK version"},
                           level="error")
        await self._log_error_bounded("system", "HL_SDK_FEATURE_MISSING", message)

    def _load_asset_meta(self):
        """Load asset metadata for precision rounding (the raw dict is kept for Exchange(meta=...))"""
        try:
            hl_rate.charge(hl_rate.W_META, 'trading')
            meta = self.info.meta()
            if meta and 'universe' in meta:
                self._hl_meta = meta
                for asset in meta['universe']:
                    self.asset_meta[asset['name']] = asset
                self._meta_at = _meta_clock()
                self.logger.info(f"📋 Loaded metadata for {len(self.asset_meta)} assets")
        except Exception as e:
            self.logger.warning(f"⚠️ Could not load asset metadata: {e}")

    def _load_spot_meta(self):
        """Load spot_meta once, so Exchange(...) is built without a constructor request (R3-M3)"""
        try:
            hl_rate.charge(hl_rate.W_SPOT_META, 'trading')
            self._hl_spot_meta = self.info.spot_meta()
        except Exception as e:
            self.logger.warning(f"⚠️ Could not load spot metadata: {e}")

    def _cached_ctor_meta(self) -> bool:
        """True when get_or_create_exchange passes cached meta= and spot_meta= (zero constructor requests)."""
        return self._hl_meta is not None and self._hl_spot_meta is not None and exchange_ctor_takes_meta()

    async def _entry_meta(self, coin: str) -> Optional[Dict]:
        """The coin's metadata, read again when it is missing or an hour old. None when the coin or its szDecimals
        is unknown: nothing is entered on a guessed precision."""
        def known():
            meta = self.asset_meta.get(coin)
            return meta if meta and isinstance(meta.get('szDecimals'), int) else None
        now = _meta_clock()
        stale = self._meta_at is None or now - self._meta_at >= META_RELOAD_S
        if (stale or known() is None) and (self._meta_tried is None or now - self._meta_tried >= META_RETRY_S):
            self._meta_tried = now
            await self._call(self._load_asset_meta)
            if self._hl_spot_meta is None:
                await self._call(self._load_spot_meta)
        return known()

    def round_size(self, coin: str, size: float) -> float:
        """Round size to asset's szDecimals precision (an entry first proves the coin through _entry_meta)"""
        return floor_to_lot(size, self.asset_meta.get(coin, {}).get('szDecimals', 2))
    
    def round_price(self, price: float, sig_figs: int = 5) -> float:
        """Round price to significant figures (HL standard)"""
        if price == 0:
            return 0
        magnitude = math.floor(math.log10(abs(price)))
        factor = 10 ** (sig_figs - 1 - magnitude)
        return round(price * factor) / factor
    
    async def get_pending_signals_batched(self) -> List[Dict]:
        """
        OPTIMIZED: Get all pending signals with user info in ONE query.
        HL SDK version.
        """
        async with self.db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT 
                    u.id as user_id,
                    u.api_key,
                    u.email,
                    u.hl_private_key_encrypted,
                    u.hl_wallet_address,
                    u.api_wallet_expires_at,
                    sd.id as delivery_id,
                    s.signal_id,
                    s.action,
                    s.symbol,
                    s.entry_price,
                    s.stop_loss,
                    s.take_profit,
                    s.leverage,
                    COALESCE(s.risk_pct, 0.02) as risk_pct,
                    s.created_at as signal_created_at,
                    (SELECT op.id FROM open_positions op
                     WHERE op.user_id = u.id AND op.status = 'needs_recovery'
                     ORDER BY op.id DESC LIMIT 1) as waiting_row_id
                FROM follower_users u
                JOIN signal_deliveries sd ON sd.user_id = u.id
                JOIN signals s ON sd.signal_id = s.id
                WHERE u.agent_active = true
                  AND u.credentials_set = true
                  AND u.access_granted = true
                  AND (
                      u.pending_invoice_id IS NULL 
                      OR u.invoice_due_date IS NULL 
                      OR u.invoice_due_date > CURRENT_TIMESTAMP
                  )
                  AND sd.acknowledged = false
                  AND s.created_at > NOW() - INTERVAL '15 minutes'
                  AND COALESCE(s.strategy, 't1') = 't1'
                ORDER BY s.created_at DESC
            """)
            
            return [dict(row) for row in rows]
    
    def decrypt_private_key(self, encrypted_key: str) -> str:
        """Decrypt Hyperliquid private key"""
        encryption_key = os.getenv("CREDENTIALS_ENCRYPTION_KEY")
        if not encryption_key:
            raise Exception("CREDENTIALS_ENCRYPTION_KEY not set")
        
        cipher = Fernet(encryption_key.encode())
        return cipher.decrypt(encrypted_key.encode()).decode()
    
    def get_or_create_exchange(self, user: Dict) -> tuple:
        """
        Get or create HL exchange instance for user.
        
        Returns: (info, exchange, wallet_address) tuple. Cached by (encrypted key, wallet): a renewal or a moved
        wallet builds a new client. CredentialError when the stored key itself is unusable.
        """
        api_key = user['api_key']
        creds = (user.get('hl_private_key_encrypted'), user.get('hl_wallet_address'))

        # Return cached
        cached = self.active_exchanges.get(api_key)
        if cached is not None:
            if cached[0] == creds:
                return cached[1]
            self.active_exchanges.pop(api_key, None)

        if not user.get('hl_private_key_encrypted'):
            raise KeyMissing(f"No encrypted credentials for user {api_key[:15]}...")

        try:
            private_key = self.decrypt_private_key(user['hl_private_key_encrypted'])
        except InvalidToken:
            raise CredentialError(f"Failed to decrypt credentials for user {api_key[:15]}...") from None

        if not private_key:
            raise CredentialError(f"Failed to decrypt credentials for user {api_key[:15]}...")

        # Derive API wallet address from private key
        try:
            account = Account.from_key(private_key)
        except ValueError:
            raise CredentialError(f"The stored key of user {api_key[:15]}... is not a private key") from None
        api_wallet_address = account.address
        
        # Main account address (what we query balances/positions for)
        # For API wallets, this differs from the derived address
        wallet_address = user.get('hl_wallet_address') or api_wallet_address
        
        # Create exchange instance
        # If API wallet differs from main account, pass account_address
        # so the SDK knows to trade on behalf of the main account
        kwargs = {}
        if wallet_address.lower() != api_wallet_address.lower():
            kwargs['account_address'] = wallet_address
        if _takes(Exchange, 'timeout'):
            kwargs['timeout'] = HL_TIMEOUT_S
        if self._cached_ctor_meta():
            # R3-M3: cached meta + spot_meta -> the SDK constructor makes no request
            exchange = Exchange(account, self.base_url, meta=self._hl_meta, spot_meta=self._hl_spot_meta, **kwargs)
        else:
            hl_rate.charge(hl_rate.W_CTOR_UNCACHED, 'trading')
            exchange = Exchange(account, self.base_url, **kwargs)

        # Cache it
        self.active_exchanges[api_key] = (creds, (self.info, exchange, wallet_address))

        return self.info, exchange, wallet_address
    
    async def acknowledge_signal(self, delivery_id: int) -> bool:
        """Claim the delivery before execution. False when it was already acknowledged (claimed elsewhere)."""
        async with self.db_pool.acquire() as conn:
            return await conn.fetchval(SQL_ACK_DELIVERY, delivery_id) is not None

    async def _claim_delivery(self, delivery_id: int, user_id: int, kind: str = 't1') -> tuple:
        """(True, None) once claimed; else (False, the needs_recovery row the delivery waits for, or None). A hold's
        claim re-checks everything the poll did (HOLD_OFFER_LIVE)."""
        if kind == 'hold':
            async with self.db_pool.acquire() as conn:
                claimed = await conn.fetchval(SQL_ACK_HOLD, delivery_id) is not None
        else:
            claimed = await self.acknowledge_signal(delivery_id)
        if claimed:
            return True, None
        async with self.db_pool.acquire() as conn:
            row = await conn.fetchrow(SQL_WAITING_ROW, user_id)
        return False, dict(row) if row is not None else None

    async def _release_delivery(self, delivery_id: int):
        async with self.db_pool.acquire() as conn:
            await conn.execute(SQL_ACK_RELEASE, delivery_id)

    async def _call(self, fn, *args, **kwargs):
        """One SDK call on the loop's 8-thread pool."""
        return await sdk_call(self._pool, fn, *args, **kwargs)

    async def _report_db_timeout(self, user, signal, code, step, seconds=None):
        """A claim or dedup step hung: no order was sent."""
        message = (f"The {step} did not finish within {DB_STEP_TIMEOUT_S if seconds is None else seconds:g} s: "
                   f"no entry was sent")
        self.logger.critical(f"   🚨 {code}: {message}")
        await notify_admin(
            title=f"{code} (HL)",
            details={"User": user.get('email'), "Signal": signal.get('signal_id'), "Handling": message},
            level="error")
        await self._log_error_bounded(user['api_key'], code, message, {"signal_id": signal.get('signal_id')})

    async def _log_error_bounded(self, *args):
        """error_logs after a failed DB step: that database may be the one that hangs, so mail FIRST, then this."""
        try:
            await _bounded(log_error_to_db(self.db_pool, *args))
        except Exception as e:
            self.logger.error(f"   ⚠️ error_logs row not written: {repr(e)[:150]}")
    
    async def get_user_equity(self, info: Info, wallet_address: str, mode: str) -> float:
        """The equity to size from, with `.free` = the margin a new trade may use. Perp modes: accountValue and
        0.95 x min(withdrawable, accountValue - totalMarginUsed). Unified: the USDC of the spot state
        (hl_account.unified_balance). Raises on anything unreadable: a zero is only ever a successful read."""
        hl_rate.charge(hl_rate.W_USER_STATE, 'trading')
        state = await self._call(info.user_state, wallet_address)
        if mode == hl_account.UNIFIED:
            hl_rate.charge(hl_account.W_SPOT_STATE, 'trading')
            spot = await self._call(info.spot_user_state, wallet_address)
            balance = hl_account.unified_balance(state, spot)
            account = _Equity(balance.equity)
            account.state = state
            account.free = max(0.0, ENTRY_MARGIN_USE * balance.free)
            return account
        if mode not in hl_account.PERP_MODES:
            raise ValueError(f'no balance rule for account mode {mode[:40]!r}')
        summary = state['marginSummary']
        equity, used = float(summary['accountValue']), float(summary['totalMarginUsed'])
        withdrawable = float(state['withdrawable'])
        if not all(math.isfinite(v) for v in (equity, used, withdrawable)):
            raise ValueError('non-finite margin figures')
        account = _Equity(equity)
        account.state = state
        account.free = max(0.0, ENTRY_MARGIN_USE * min(withdrawable, equity - used))
        return account

    # ---------------- entry rules and retries (parity 1.6)
    def _entry_refusal(self, user: Dict, signal: Dict, plan: EntryPlan = T1_PLAN) -> Optional[tuple]:
        """(report key, code, why) when this entry is refused by a rule that needs no venue read, else None. The one
        rule for the hold poll (before places are filled) and for the check before the claim."""
        expires = user.get('api_wallet_expires_at')
        if isinstance(expires, datetime) and expires.tzinfo is not None:
            expires = expires.astimezone(timezone.utc).replace(tzinfo=None)
        delivery = signal.get('delivery_id') or user['id']
        lists = (ALLOWLIST_ENV, HOLD_ALLOWLIST_ENV) if plan.kind == 'hold' else (ALLOWLIST_ENV,)
        missing = [env for env in lists if not hold_guard.user_allowed(
            hold_guard.parse_allowlist(os.getenv(env)), user['id'], user.get('email'))]
        if signal.get('symbol') != plan.symbol:
            return (('symbol', signal.get('signal_id')), 'ENTRY_SYMBOL_REFUSED',
                    f"Only {plan.symbol} is traded: {signal.get('symbol')!r} is not entered")
        if missing:
            return (('allow', delivery), 'ENTRY_NOT_ALLOWLISTED',
                    f"User {user['id']} is not on {' and '.join(missing)}")
        if isinstance(expires, datetime) and expires - datetime.utcnow() < timedelta(days=plan.min_key_days):
            return (('key', delivery), 'ENTRY_KEY_EXPIRING',
                    f"The API wallet expires within {plan.min_key_days} days ({expires:%Y-%m-%d}): renew it at "
                    "/setup; no new entry is made")
        return None

    def _refusal_due(self, key, code, why) -> bool:
        """Each refusal is reported once, not every poll: True when its mail and error row are now to be sent."""
        now = _mono()
        self._refused = {k: t for k, t in self._refused.items() if now - t < WAIT_ALARM_KEEP_S}
        if key in self._refused:
            return False
        self._refused[key] = now
        self.logger.warning(f"   ⏭️ {code}: {why}")
        return code != 'ENTRY_NOT_ALLOWLISTED'     # the allowlist is the owner's own switch, not a fault

    async def _send_refusal(self, user: Dict, signal: Dict, code: str, why: str):
        await notify_admin(title=f"{code} (HL)",
                           details={"User": user.get('email'), "Signal": signal.get('signal_id'), "Handling": why},
                           level="warning")
        await self._log_error_bounded(user['api_key'], code, why, {"signal_id": signal.get('signal_id')})

    async def _refused_before_claim(self, user: Dict, signal: Dict, plan: EntryPlan = T1_PLAN) -> bool:
        """True when _entry_refusal refuses this entry. The delivery stays unclaimed."""
        refusal = self._entry_refusal(user, signal, plan)
        if refusal is None:
            return False
        key, code, why = refusal
        if self._refusal_due(key, code, why):
            await self._send_refusal(user, signal, code, why)
        return True

    async def _release_for_retry(self, user: Dict, signal: Dict, hold: '_EntryHold', code: str, why: str) -> bool:
        """A read failed and NO order was sent: the delivery goes back to unclaimed, to be retried inside its 15
        minutes. One alarm per delivery. Never call this once an order may have been sent."""
        hold.release()
        delivery_id = signal.get('delivery_id')
        first = True
        if delivery_id:
            try:
                await _bounded(self._release_delivery(delivery_id))
            except Exception as e:
                self.logger.critical(f"   🚨 delivery {delivery_id} not released: {repr(e)[:200]}")
            now = _mono()
            self._deferred = {d: v for d, v in self._deferred.items() if now - v[1] < WAIT_ALARM_KEEP_S}
            failures = self._deferred.get(delivery_id, (0, 0))[0] + 1
            self._deferred[delivery_id] = (failures, now)
            first = failures == 1
        self.logger.warning(f"   ⏭️ {code}: {user['api_key'][:15]}...: {why}")
        if first:
            handling = f"{why}. No order was sent; retried until the signal is 15 minutes old"
            await notify_admin(title=f"{code} (HL)",
                               details={"User": user.get('email'), "Signal": signal.get('signal_id'),
                                        "Handling": handling},
                               level="error")
            await self._log_error_bounded(user['api_key'], code, handling, {"signal_id": signal.get('signal_id')})
        return False

    async def _report_paced(self, plan: EntryPlan = T1_PLAN):
        """Entries of one kind held back by the weight ceiling for over 3 minutes: one alarm an hour, per kind."""
        now = _mono()
        since, seen, alarmed = self._paced.get(plan.kind) or (now, now, None)
        if now - seen > ENTRY_PACED_GAP_S:
            since = now
        due = (now - since > ENTRY_PACED_ALARM_AFTER_S
               and (alarmed is None or now - alarmed >= ENTRY_PACED_ALARM_EVERY_S))
        self._paced[plan.kind] = (since, now, now if due else alarmed)   # before any await: one alarm, not one per user
        if not due:
            return
        code, what = (('HOLD_PACED_BY_WEIGHT', 'BNB hold entries') if plan.kind == 'hold'
                      else ('ENTRY_PACED_BY_WEIGHT', 'New entries'))
        message = (f"{what} have been held back for {int(now - since)} s: the Hyperliquid request weight stays "
                   f"above {ENTRY_WEIGHT_CEILING - plan.weight_reserve}. A signal expires after 15 minutes")
        self.logger.critical(f"🚨 {code}: {message}")
        await notify_admin(title=f"{code} (HL)", details={"Handling": message}, level="error")
        await self._log_error_bounded("system", code, message)

    def _waits_for_retry(self, delivery_id) -> bool:
        failed = self._deferred.get(delivery_id)
        return failed is not None and failed[0] > 1 and _mono() - failed[1] < ENTRY_RETRY_BACKOFF_S

    async def _other_slot(self, user_id, kind) -> Optional[Slot]:
        """The one open row of the other kind, on the other kind's coin; else None (then everything blocks).
        Raises on a failed read."""
        async with self.db_pool.acquire() as conn:
            rows = [dict(r) for r in await conn.fetch(SQL_OTHER_SLOT, user_id, kind)]
        if len(rows) != 1:
            return None
        row = rows[0]
        coin = row.get('hl_coin') or convert_symbol_to_hl(row.get('symbol') or '')
        side = {'BUY': 1, 'LONG': 1, 'SELL': -1, 'SHORT': -1}.get(str(row.get('side') or '').upper())
        if coin != OTHER_COIN.get(kind) or side is None:
            return None
        sz = self.asset_meta.get(coin, {}).get('szDecimals')
        lot = 10 ** -sz if isinstance(sz, int) else 0.0
        max_qty = float(row['quantity']) - float(row.get('close_fill_qty') or 0) + lot / 2
        oids = (follower_guard.real_oid(row.get(k)) for k in ('tp_order_id', 'sl_order_id'))
        stop = float(row.get('target_sl') or 0)
        return Slot(row['id'], coin, side, max_qty, frozenset(str(o) for o in oids if o),
                    stop if math.isfinite(stop) and stop > 0 else None)

    async def check_any_open_positions_or_orders(
        self, info: Info, exchange: Exchange, wallet_address: str,
        user_short: str, user_id: int = None, signal_id: str = None, kind: str = 't1'
    ) -> tuple:
        """
        SAFETY CHECK: Verify user has NO open positions or orders.

        Returns: (has_open, reason_string)
        - (True, "reason") → SKIP trade
        - (False, None) → safe to trade

        Wave 1 (C42): FAIL CLOSED. A position-read error, an order-read error or any other error returns
        (True, reason) and logs DEDUP_SKIPPED_READ_ERROR: a flaky read must never stack a second position.
        The calls run on the loop's thread pool; CHECK 2 (any open order) is unchanged.
        HL SDK version.

        Wave 3: the other kind's one open row (_other_slot) is not a reason to skip: its position (same coin and
        side, no bigger than ours) and its two recorded order ids are ours.
        """
        try:
            # ===== CHECK 0: Database check for existing position on same signal =====
            if user_id and signal_id:
                async with self.db_pool.acquire() as conn:
                    signal_int_id = await conn.fetchval(
                        "SELECT id FROM signals WHERE signal_id = $1 LIMIT 1", signal_id
                    )

                    if signal_int_id:
                        existing_position = await conn.fetchval("""
                            SELECT COUNT(*) FROM open_positions
                            WHERE user_id = $1 AND signal_id = $2 AND entry_order_id <> 'not-entered'
                        """, user_id, int(signal_int_id))

                        if existing_position and existing_position > 0:
                            self.logger.warning(f"   🚫 {user_short}: Position already exists for signal")
                            return (True, "Position already exists for this signal")

                        recent_trade = await conn.fetchval("""
                            SELECT COUNT(*) FROM trades
                            WHERE user_id = $1 AND signal_id = $2::text
                            AND closed_at > NOW() - INTERVAL '60 seconds'
                        """, user_id, str(signal_int_id))

                        if recent_trade and recent_trade > 0:
                            self.logger.warning(f"   🚫 {user_short}: Trade recently closed for signal")
                            return (True, "Trade recently closed for this signal")

            # the slot is read before the venue; a failed read releases the delivery like a failed venue read
            try:
                slot = await self._other_slot(user_id, kind) if user_id else None
            except Exception as e:
                self.logger.warning(f"   ⚠️ {user_short}: Error reading the other open row: {e}")
                return (True, ReadFailed(f"Open-row check failed ({type(e).__name__}) - skipping to avoid stacking"))

            # ===== CHECK 1: Any open positions (any symbol) =====
            try:
                hl_rate.charge(hl_rate.W_USER_STATE, 'trading')
                state = await self._call(info.user_state, wallet_address)
                # QC money-followers-6: None, {}, the SDK's {'error': 'Could not parse JSON: ...'} -> read error
                for coin, szi in _foreign_positions(state, slot):
                    side = 'LONG' if szi > 0 else 'SHORT'
                    self.logger.warning(
                        f"   🚫 {user_short}: Found open position - {coin} {side} ({abs(szi)} units)"
                    )
                    return (True, f"Open position exists: {coin} {side}")
            except Exception as e:
                self.logger.warning(f"   ⚠️ {user_short}: Error fetching positions: {e}")
                await log_error_to_db(self.db_pool, user_short, "DEDUP_SKIPPED_READ_ERROR",
                    f"positions: {str(e)[:200]}", {"signal_id": signal_id})
                return (True, ReadFailed(f"Position check failed ({type(e).__name__}) - skipping to avoid stacking"))

            # ===== CHECK 2: Any open orders =====
            try:
                hl_rate.charge(hl_rate.W_OPEN_ORDERS, 'trading')
                open_orders = await self._call(info.open_orders, wallet_address)
                if not isinstance(open_orders, list):
                    raise ValueError(f"unrecognised open_orders shape: {str(open_orders)[:120]}")   # QC money-followers-6
                open_orders = [o for o in open_orders
                               if not (slot is not None and o.get('coin') == slot.coin
                                       and str(o.get('oid')) in slot.order_ids)]
                if len(open_orders) > 0:
                    coins_with_orders = set(o.get('coin', 'Unknown') for o in open_orders)
                    self.logger.warning(
                        f"   🚫 {user_short}: Found {len(open_orders)} open order(s) on: {', '.join(coins_with_orders)}"
                    )
                    return (True, OpenOrders(f"Open orders exist: {len(open_orders)} orders"))
            except Exception as e:
                self.logger.warning(f"   ⚠️ {user_short}: Error fetching open orders: {e}")
                await log_error_to_db(self.db_pool, user_short, "DEDUP_SKIPPED_READ_ERROR",
                    f"open orders: {str(e)[:200]}", {"signal_id": signal_id})
                return (True, ReadFailed(f"Order check failed ({type(e).__name__}) - skipping to avoid stacking"))

            return (False, None)

        except Exception as e:
            self.logger.error(f"   ❌ {user_short}: Error in safety check: {e}")
            await log_error_to_db(self.db_pool, user_short, "SAFETY_CHECK_ERROR", str(e))
            await log_error_to_db(self.db_pool, user_short, "DEDUP_SKIPPED_READ_ERROR",
                f"safety check: {str(e)[:200]}", {"signal_id": signal_id})
            return (True, ReadFailed("Safety check error - skipping"))  # fail closed: never trade on an unverified account

    async def execute_trade(self, user: Dict, signal: Dict, plan: EntryPlan = T1_PLAN) -> bool:
        """
        Execute trade for a user on Hyperliquid.

        Position sizing formula (2% risk):
        - risk_amount = equity * risk_pct
        - risk_per_unit = |entry - stop_loss|
        - position_size = risk_amount / risk_per_unit
        - DO NOT multiply by leverage!

        Wave 1 bracket flow: in-flight token -> acknowledge -> dedup (fail closed) -> one-shot IOC entry
        (_entry_shot; only a rejection is retried, an unknown outcome is settled by its cloid, never re-sent) ->
        fill confirmation (totalSz, else user_state polls; no blind sleep) ->
        SL (stop-market) FIRST -> TP -> live-size cross-check -> promote the pre-row to 'open'. The needs_recovery
        pre-row is written BEFORE the IOC, so every exit (a process kill included) reached after the entry may have
        filled ends with an SL + an 'open' row, or with that same row left needs_recovery for the guardian's
        recovery lane (I19). Users are entered one at a time (the entry lock) up to the IOC.

        Wave 3: `plan` is the kind of entry ('t1' or the BNB 'hold': stop only, its own claim and sizing). A user
        already in flight is left for a later poll: no two entries, or an entry beside a sale, at once. ADA marks the
        user first; a hold only once it has the entry lock, so a hold that just queues blocks nothing of its user.
        """
        if (signal.get('strategy') or 't1') != plan.kind:
            self.logger.error(f"   ❌ signal {signal.get('signal_id')} is not a {plan.kind} signal: not entered")
            return False
        hold = _EntryHold(self._entry_lock)
        try:
            if plan.kind != 'hold':
                if follower_guard.is_inflight(user['id']):
                    return False
                hold.token = follower_guard.mark(user['id'])     # I12: no await since the check, before the claim
            return await self._execute_trade_body(user, signal, hold, plan)
        finally:
            hold.release()
            if hold.token is not None:
                follower_guard.clear(user['id'], hold.token)     # A6: follower_guard also ends it with this task

    async def _execute_trade_body(self, user: Dict, signal: Dict, hold: _EntryHold,
                                  plan: EntryPlan = T1_PLAN) -> bool:
        if await self._refused_before_claim(user, signal, plan):
            return False
        if signal.get('delivery_id') and self._waits_for_retry(signal['delivery_id']):
            return False
        await hold.acquire()   # BEFORE the acknowledgment; released right after the IOC, else on every exit
        if plan.kind != 'hold':
            # a token stops counting after 600 s, and the queue above can be longer: setup must see this user in
            # flight from here on. No await between the two
            queued, hold.token = hold.token, follower_guard.mark(user['id'])
            follower_guard.clear(user['id'], queued)
        if plan.kind == 'hold':
            if not self._ada_idle.is_set() or follower_guard.is_inflight(user['id']):
                hold.release()     # ADA goes first: unclaimed, a later cycle takes it
                return False
            hold.token = follower_guard.mark(user['id'])     # I12: no await since the check, before the claim
        user_api_key = user['api_key']
        user_short = user_api_key[:15] + "..."
        delivery_id = signal.get('delivery_id')
        stage = 'pre_entry'   # 'entry_sent' once the IOC returned an order; 'done' after the promotion attempt,
        post = {}             # a needs_recovery record, or a verified-flat clean exit
        row_id = None         # the pre-row: ONE open_positions row per trade, never a second INSERT

        # ==================== EARLY ACKNOWLEDGMENT ====================
        if delivery_id and hl_rate.window()[0] + plan.weight_reserve > ENTRY_WEIGHT_CEILING:
            hold.release()     # pacing: unclaimed until a later poll
            await self._report_paced(plan)
            return False
        # checked again right before the claim: the switch may have gone since the poll
        if plan.kind == 'hold' and not (delivery_id and str(signal.get('action')).upper() == 'BUY'
                                        and config.hold_switch()['effective']):
            hold.release()
            return False
        if plan.kind == 'hold' and HOLD_COIN not in self.asset_meta:
            hold.release()
            await self._report_hold_market_missing()
            return False
        if delivery_id:
            try:
                claimed, waiting_row = await _bounded(self._claim_delivery(delivery_id, user['id'], plan.kind))
            except TimeoutError:
                hold.release()
                await self._report_db_timeout(user, signal, "ENTRY_CLAIM_TIMEOUT", "delivery claim")
                return False
            if not claimed:
                hold.release()
                if waiting_row is None:
                    self.logger.warning(f"   ⏭️ {user_short}: delivery already claimed or expired - not entering")
                else:
                    await self._report_blocked_entry(user, signal, convert_symbol_to_hl(signal['symbol']),
                                                     dict(waiting_row, released=True))
                return False
            self.logger.info(f"   🔒 {user_short}: Signal acknowledged (preventing re-execution)")

        try:
            # The poll's key and wallet may be old: setup may have saved new ones since. Read again now that this
            # user is in flight (setup refuses a new wallet from here on); anything else is left to the next poll.
            try:
                async def stored():
                    async with self.db_pool.acquire() as conn:
                        return await conn.fetchrow(SQL_CREDS, user['id'])
                fresh = await _bounded(stored())
                if fresh is None:
                    raise LookupError('the user row is gone')
            except Exception as e:
                return await self._release_for_retry(user, signal, hold, "ENTRY_CREDENTIALS_UNREADABLE",
                    f"The stored key and wallet could not be read ({type(e).__name__})")
            if any(fresh[k] != user.get(k) for k in ('hl_private_key_encrypted', 'hl_wallet_address')):
                return await self._release_for_retry(user, signal, hold, "ENTRY_CREDENTIALS_CHANGED",
                    "The key or wallet changed after this poll read it")

            # Get exchange
            try:
                info, exchange, wallet_address = await self._call(self.get_or_create_exchange, user)
            except CredentialError as cred_error:
                hold.release()
                self.logger.warning(f"   ⚠️ {user_short}: Skipping - {cred_error}")
                await log_error_to_db(
                    self.db_pool, user_api_key, "CREDENTIALS_NOT_FOUND",
                    str(cred_error), {"signal_id": signal.get('signal_id')}
                )
                return False
            except Exception as e:
                return await self._release_for_retry(user, signal, hold, "ENTRY_CLIENT_UNAVAILABLE",
                    f"The exchange client could not be built ({type(e).__name__}: {str(e)[:150]})")

            # Convert symbol
            api_symbol = signal['symbol']
            coin = convert_symbol_to_hl(api_symbol)

            self.logger.info(f"   📊 {user_short}: Executing {signal['action']} {api_symbol} (coin={coin})")

            # ===== SAFETY CHECK (fail closed) =====
            try:
                # half as long again as a DB step: two 10 s reads must fit (30 s)
                has_open, reason = await _bounded(self.check_any_open_positions_or_orders(
                    info, exchange, wallet_address, user_short,
                    user_id=user['id'], signal_id=signal.get('signal_id'), kind=plan.kind
                ), DB_STEP_TIMEOUT_S * 1.5)
            except TimeoutError:
                return await self._release_for_retry(user, signal, hold, "ENTRY_DEDUP_TIMEOUT",
                    f"The dedup check did not finish within {DB_STEP_TIMEOUT_S * 1.5:g} s")
            if has_open:
                if isinstance(reason, ReadFailed):
                    return await self._release_for_retry(user, signal, hold, "ENTRY_READ_FAILED", reason)
                self.logger.warning(f"   ⏭️ {user_short}: SKIPPING TRADE - {reason}")
                if isinstance(reason, OpenOrders):
                    hold.release()
                    await self._report_open_orders(user, signal, reason)
                return False

            try:          # again, for the sizing and the shot
                slot = await _bounded(self._other_slot(user['id'], plan.kind))
            except Exception as e:
                return await self._release_for_retry(user, signal, hold, "ENTRY_READ_FAILED",
                    f"The other open row could not be read ({type(e).__name__})")

            meta = await self._entry_meta(coin)
            if meta is None or not isinstance(meta.get('maxLeverage'), int):
                return await self._release_for_retry(user, signal, hold, "ENTRY_NO_METADATA",
                    f"No asset metadata (szDecimals, maxLeverage) for {coin}")

            mode = await self._call(hl_account.read_account_mode, info, wallet_address, 'trading')
            if mode is None:
                return await self._release_for_retry(user, signal, hold, "ENTRY_MODE_UNREADABLE",
                    "The account mode (userAbstraction) could not be read")
            if not hl_account.mode_accepted(mode):
                hold.release()
                why = (f"Account mode {mode[:40]!r} is not supported (accepted: "
                       f"{', '.join(sorted(hl_account.accepted_modes()))}{_ignored_modes_text()}): no entry was sent. "
                       "Switch the Hyperliquid "
                       f"account to {'unified or ' if hl_account.unified_enabled() else ''}standard mode")
                await notify_admin(title="ENTRY_ACCOUNT_MODE_REFUSED (HL)",
                                   details={"User": user.get('email'), "Handling": why}, level="error")
                await log_error_to_db(self.db_pool, user_api_key, "ENTRY_ACCOUNT_MODE_REFUSED", why,
                    {"signal_id": signal.get('signal_id')})
                return False
            if plan.kind == 'hold' and mode == hl_account.UNIFIED and not hl_account.unified_hold_enabled():
                hold.release()     # the owner's own switch: no mail, and a later daily offer is judged afresh
                why = "The BNB hold is switched off for unified accounts"
                self.logger.info(f"   ⏭️ HOLD_UNIFIED_OFF: {user_short}: {why}")
                await log_error_to_db(self.db_pool, user_api_key, "HOLD_UNIFIED_OFF", why,
                    {"signal_id": signal.get('signal_id')})
                return False

            # Get equity
            try:
                equity = await self.get_user_equity(info, wallet_address, mode)
            except hl_account.SharedMargin as e:
                return await self._refuse_hold(user, signal, hold, 'ENTRY_SHARED_MARGIN', f"{e}: no entry was sent")
            except Exception as e:
                return await self._release_for_retry(user, signal, hold, "ENTRY_BALANCE_UNREADABLE",
                    f"The balance could not be read ({type(e).__name__}: {str(e)[:150]})")
            if equity <= 0:
                self.logger.error(f"   ❌ {user_short}: No equity found")
                if plan.kind == 'hold':
                    return await self._refuse_hold(user, signal, hold, 'HOLD_NO_EQUITY',
                        "The account holds no equity: the BNB hold is not entered")
                return False

            # ==================== VALIDATE AND SIZE ====================
            if plan.kind == 'hold':
                sized = await self._size_hold(user, signal, hold, info, equity, slot, coin)
            else:
                sized = await self._size_t1(user, signal, hold, equity, meta, coin)
            if sized is False:
                return False
            action, quantity, leverage, entry_price, stop_loss, take_profit = sized
            if plan.kind == 't1' and slot is not None:
                if not await self._stress_ok(user, signal, hold, info, equity, slot, coin, action, quantity,
                                             self.round_price(stop_loss)):
                    return False

            # ==================== SET LEVERAGE ====================
            try:
                reply = await self._call(self._set_leverage, exchange, leverage, coin)
            except Exception as e:
                reply = f"{type(e).__name__}: {e}"
            if not (isinstance(reply, dict) and reply.get('status') == 'ok'):
                return await self._release_for_retry(user, signal, hold, "ENTRY_LEVERAGE_FAILED",
                    f"Leverage {leverage}x could not be set ({str(reply)[:150]})")
            self.logger.info(f"   ⚙️ Leverage set to {leverage}x")

            # ==================== EXECUTE 3-ORDER BRACKET (SL FIRST) ====================

            is_buy = action.upper() == 'BUY'
            user_email = user.get('email', 'unknown')
            sl_price = self.round_price(stop_loss)
            tp_price = self.round_price(take_profit) if plan.has_tp else None
            min_price = stop_loss * HOLD_MIN_STOP_DISTANCE if plan.kind == 'hold' else None

            # ===== PRE-ROW: a needs_recovery row exists BEFORE the IOC can (one attempt, never retried) =====
            t_pre = _mono()
            try:
                row_id, blocker = await _bounded(self._write_pre_row(
                    user, signal, coin, action.upper(), quantity, leverage, entry_price, tp_price, sl_price, plan.kind))
            except Exception as e:
                hold.release()
                self.logger.critical(f"   🚨 ENTRY_PRE_ROW_FAILED: {repr(e)[:200]} - no entry sent")
                await notify_admin(
                    title="ENTRY_PRE_ROW_FAILED (HL)",
                    details={"User": user_email, "Coin": coin, "Side": action, "Error": repr(e)[:300],
                             "Handling": "The pre-entry row could not be written: no entry was sent"},
                    level="error")
                await self._log_error_bounded(user_api_key, "ENTRY_PRE_ROW_FAILED",
                    f"Pre-entry row not written, no entry was sent: {repr(e)[:200]}",
                    {"coin": coin, "signal_id": signal.get('signal_id')})
                return False
            if blocker is not None:
                hold.release()
                if blocker.get('master_closed'):   # terminal: the delivery stays acknowledged
                    why = "The master already closed this trade: no entry was sent"
                    self.logger.warning(f"   ⏭️ ENTRY_MASTER_ALREADY_CLOSED: {user_short}: {why}")
                    await log_error_to_db(self.db_pool, user_api_key, "ENTRY_MASTER_ALREADY_CLOSED", why,
                        {"coin": coin, "signal_id": signal.get('signal_id')})
                    return False
                await self._report_blocked_entry(user, signal, coin, blocker)
                return False

            # unified: the shot reads the balance again, against what this entry was sized from
            pooled = ((float(equity), quantity * entry_price / leverage) if mode == hl_account.UNIFIED else None)

            # ===== THE SHOT: flat read, price check, start limit and submit in ONE thread job (_entry_shot) =====
            self.logger.info(f"   📝 Placing entry IOC order...")
            for attempt in range(1, ENTRY_MAX_ATTEMPTS + 1):
                if attempt > 1:
                    await asyncio.sleep(2 ** (attempt - 2))
                cloid = hl_orders.make_cloid(hl_orders.Leg.ENTRY, row_id, attempt)
                # Released BEFORE the job is queued, so a slow request and a retry's sleeps hold nobody up.
                # NO await may sit between the release and the queuing.
                hold.release()
                shot = self._call(self._entry_shot, info, exchange, wallet_address, coin, is_buy, quantity,
                                  sl_price, tp_price, cloid, t_pre, slot, min_price, pooled)
                # cancelled from here on: the thread still runs, and the 'pending-entry' row stays for the lane
                code, detail = await shot
                if code != 'sent' or detail.outcome != hl_orders.Outcome.REJECTED:
                    break
                self.logger.warning(f"   ⚠️ Entry rejected (attempt {attempt}/{ENTRY_MAX_ATTEMPTS}): {detail.error}")

            if code != 'sent':
                await self._mark_not_entered(row_id)   # nothing was sent (earlier attempts were rejected)
                if attempt == 1 and isinstance(detail, ReadFailed):   # never after a submit, even a rejected one
                    return await self._release_for_retry(user, signal, hold, code, detail)
                await self._report_not_sent(user, signal, coin, action, row_id, code, detail)
                return False

            if detail.outcome == hl_orders.Outcome.REJECTED:
                await self._mark_not_entered(row_id)   # only definitive rejections: nothing was entered
                self.logger.error(f"   ❌ Entry order FAILED - ABORTING TRADE")
                await notify_admin(
                    title="🚨 CRITICAL: Entry Order Failed (HL)",
                    details={"User": user_email, "Coin": coin, "Side": action, "Quantity": quantity,
                             "Attempts": ENTRY_MAX_ATTEMPTS, "Final Error": str(detail.error)[:500]},
                    level="error")
                await log_error_to_db(self.db_pool, user_api_key, "ENTRY_ORDER_FAILED",
                    "Entry failed after all retries", {"coin": coin, "side": action, "quantity": quantity})
                return False

            settled, unexpected = True, False
            if detail.outcome == hl_orders.Outcome.FILLED:
                entry_order = {'id': str(detail.oid), 'avgPx': detail.avg_px, 'totalSz': detail.filled_sz}
            elif detail.outcome == hl_orders.Outcome.RESTING:
                entry_order = {'id': str(detail.oid)}
            else:                                      # UNKNOWN: never re-sent
                reply = detail.response
                if isinstance(reply, dict) and reply.get('status') == 'ok':
                    unexpected = True
                    ou._spawn_background(ou._notify_unexpected_status(
                        'Entry', coin, first_status(reply), user_email, user_api_key))
                self.logger.critical(f"   🚨 Entry outcome unknown ({str(detail.error)[:150]}) - NOT re-sending, "
                                     f"asking by its client order id")
                verdict, entry_order = await self._settle_entry(
                    info, wallet_address, coin, is_buy, quantity, detail)
                if verdict == 'not_entered':
                    await self._mark_not_entered(row_id)   # the delivery stays acknowledged: a missed trade
                    why = f"the entry order did not trade ({entry_order}) - not entered"
                    self.logger.critical(f"   🚨 ENTRY_ORDER_NOT_LANDED: {why}")
                    await log_error_to_db(self.db_pool, user_api_key, "ENTRY_ORDER_NOT_LANDED", why,
                        {"coin": coin, "row_id": row_id, "signal_id": signal.get('signal_id')})
                    await notify_admin(
                        title="ENTRY_ORDER_NOT_LANDED (HL)",
                        details={"User": user_email, "Coin": coin, "Side": action, "Row": row_id, "Handling": why},
                        level="warning")
                    return False
                settled = verdict == 'filled'

            stage = 'entry_sent'
            # No DB statement on the normal path from here to the end of TP placement: it would yield to other
            # users while this position is naked or lacks its TP.
            post.update(info=info, exchange=exchange, wallet=wallet_address, coin=coin, side=action.upper(),
                        qty=quantity, leverage=leverage, entry_order_id=str(entry_order.get('id')),
                        entry_fill_price=entry_order.get('avgPx'), sl_oid=None, tp_oid=None, row_id=row_id)
            self.logger.info(f"   ✅ Entry: {entry_order['id']}")

            # ==================== CONFIRM THE FILL (no blind sleep) ====================
            bracket_qty, confirmed_px = None, None
            if settled:
                bracket_qty, confirmed_px = await self._confirm_entry_fill(
                    info, wallet_address, coin, is_buy, entry_order)
            if bracket_qty is None:
                # No bracket is sent: HL reduce-only triggers can rest on a flat account and block dedup CHECK 2.
                self.logger.critical(f"   🚨 ENTRY_UNCONFIRMED: no {coin} position seen - recording needs_recovery")
                recorded = await self._record_unprotected_position(
                    user, signal, coin, action.upper(), quantity, leverage, entry_order.get('id'),
                    entry_order.get('avgPx'), reason='ENTRY_UNCONFIRMED', row_id=row_id)
                await log_error_to_db(self.db_pool, user_api_key, "ENTRY_UNCONFIRMED",
                    f"No {coin} position after the IOC (oid {entry_order.get('id')}); no bracket sent",
                    {"coin": coin, "side": action, "quantity": quantity})
                await notify_admin(
                    title="ENTRY_UNCONFIRMED (HL)",
                    details={"User": user_email, "Coin": coin, "Side": action, "Quantity": quantity,
                             "Entry Order": entry_order.get('id'),
                             "Handling": ("needs_recovery row written; the guardian recovery lane owns it"
                                          if recorded else
                                          f"Recovery row {row_id} could not be updated (see "
                                          "NEEDS_RECOVERY_RECORD_FAILED): the pre-entry row still stands and the "
                                          "recovery lane acts about 3 minutes after the entry - check the account")},
                    level="error")
                stage = 'done'
                return False
            if bracket_qty < quantity:
                self.logger.warning(f"   ⚠️ Partial fill: confirmed {bracket_qty} < requested {quantity}; bracket sized to {bracket_qty}")
            entry_fill_price = entry_order.get('avgPx') or confirmed_px or entry_price
            post.update(qty=bracket_qty, entry_fill_price=entry_fill_price)

            # 2. Stop-loss trigger order FIRST (market, reduce-only), sized to the confirmed fill
            self.logger.info(f"   📝 Placing stop-loss order...")
            sl_order = await place_sl_order_with_retry(
                exchange=exchange, coin=coin, is_buy=not is_buy,
                quantity=bracket_qty, sl_price=sl_price,
                user_email=user_email, user_api_key=user_api_key,
                info=info, wallet=wallet_address, position_id=row_id, executor=self._pool
            )

            if sl_order and sl_order.get('unknown'):
                # a stop may rest: never close over it; the recovery lane re-reads and repairs
                await self._record_unprotected_position(
                    user, signal, coin, action.upper(), bracket_qty, leverage, entry_order.get('id'),
                    entry_fill_price, reason='SL_PLACE_UNKNOWN', row_id=row_id)
                why = ("The stop-loss outcome could not be read: it may or may not rest. Not re-sent and not closed; "
                       "the guardian recovery lane owns the row")
                await log_error_to_db(self.db_pool, user_api_key, "SL_PLACE_UNKNOWN", why,
                    {"coin": coin, "row_id": row_id})
                await notify_admin(
                    title="SL_PLACE_UNKNOWN (HL)",
                    details={"User": user_email, "Coin": coin, "Row": row_id, "Handling": why},
                    level="error")
                stage = 'done'
                return False

            if not sl_order or not sl_order.get('id'):
                self.logger.error(f"   ❌ SL order FAILED - EMERGENCY CLOSE!")
                closed = await self._emergency_close_position(
                    exchange, info, wallet_address, coin, not is_buy, bracket_qty,
                    user_email, user_api_key, entry_order['id'],
                    reason="SL order failed after all retries", position_id=row_id, user_id=user['id']
                )
                if closed and sl_order:
                    cancel_superseded(exchange, coin, sl_order['superseded'], executor=self._pool, user=user_email)
                if not closed:
                    await self._record_unprotected_position(
                        user, signal, coin, action.upper(), bracket_qty, leverage, entry_order.get('id'),
                        entry_fill_price, reason='SL_FAILED_CLOSE_FAILED', row_id=row_id)
                stage = 'done'
                return False

            sl_oid = str(sl_order['id'])
            post['sl_oid'] = sl_oid
            self.logger.info(f"   ✅ SL @ ${sl_price}: {sl_oid}")

            # 3. Take-profit trigger order SECOND (limit, reduce-only); a hold has none
            tp_order = None
            if plan.has_tp:
                self.logger.info(f"   📝 Placing take-profit order...")
                tp_order = await place_tp_order_with_retry(
                    exchange=exchange, coin=coin, is_buy=not is_buy,
                    quantity=bracket_qty, tp_price=tp_price,
                    user_email=user_email, user_api_key=user_api_key,
                    info=info, wallet=wallet_address, position_id=row_id, executor=self._pool
                )

            if tp_order and tp_order.get('id'):
                post['tp_oid'] = str(tp_order['id'])
                self.logger.info(f"   ✅ TP @ ${tp_price}: {tp_order['id']}")
            elif tp_order:
                # unreadable: the SL rests, so nothing is closed in any mode (the TP attempt is cancelled by cloid)
                why = ("The take-profit outcome could not be read. The position is kept under its stop-loss with no "
                       "TP recorded" + ("; the guardian re-places it" if follower_guard.guardian_mode(GUARDIAN_MODES)
                                        == 'enforce' else "; place a TP by hand if wanted"))
                await log_error_to_db(self.db_pool, user_api_key, "TP_PLACE_UNKNOWN", why,
                    {"coin": coin, "sl_order_id": sl_oid, "row_id": row_id})
                await notify_admin(
                    title="TP_PLACE_UNKNOWN - position kept under its SL (HL)",
                    details={"User": user_email, "Coin": coin, "SL Order": sl_oid, "TP Price": tp_price,
                             "Handling": why},
                    level="warning")
            elif not plan.has_tp:
                pass
            elif follower_guard.guardian_mode(GUARDIAN_MODES) == 'enforce':
                # Keep the SL-protected position: the guardian re-places the TP (TP-failure-keep, enforce only)
                self.logger.error(f"   ❌ TP order FAILED - keeping the SL-protected position (GUARDIAN_MODE=enforce)")
                await log_error_to_db(self.db_pool, user_api_key, "TP_PLACE_FAILED",
                    "TP failed after all retries; position kept under its SL, the guardian re-places the TP",
                    {"coin": coin, "sl_order_id": sl_oid})
                await notify_admin(
                    title="TP_PLACE_FAILED - position kept under its SL (HL)",
                    details={"User": user_email, "Coin": coin, "SL Order": sl_oid, "TP Price": tp_price},
                    level="warning")
            else:
                # R3-M1: close FIRST while the SL is live; cancel the SL only once the close is verified flat
                self.logger.error(f"   ❌ TP order FAILED - EMERGENCY CLOSE (SL kept until verified flat)")
                closed = await self._emergency_close_position(
                    exchange, info, wallet_address, coin, not is_buy, bracket_qty,
                    user_email, user_api_key, entry_order['id'],
                    reason="TP order failed after all retries", sl_placed=True, position_id=row_id,
                    user_id=user['id']
                )
                if closed:
                    if not await cancel_order_verified(exchange, coin, sl_oid, 'Leftover SL after TP-failure close'):
                        await self._record_unprotected_position(
                            user, signal, coin, action.upper(), bracket_qty, leverage, entry_order.get('id'),
                            entry_fill_price, sl_order_id=sl_oid, reason='LEFTOVER_SL_CANCEL_FAILED',
                            row_id=row_id)
                else:
                    await self._record_unprotected_position(
                        user, signal, coin, action.upper(), bracket_qty, leverage, entry_order.get('id'),
                        entry_fill_price, sl_order_id=sl_oid, reason='TP_FAILED_CLOSE_FAILED', row_id=row_id)
                stage = 'done'
                return False

            for leg, order in (('Entry', {'unexpected': unexpected}), ('SL', sl_order), ('TP', tp_order)):
                await self._log_unexpected_status(user_api_key, leg, coin, order)

            # ==================== SIZE CROSS-CHECK (QC money-followers-2) ====================
            row_qty = bracket_qty
            live_qty = await self._live_size_above_bracket(info, wallet_address, coin, is_buy, bracket_qty)
            if live_qty is not None:
                # the rest may be units the customer bought in the meantime: only our own entry's fills grow the row
                proven = await self._proven_entry_size(info, wallet_address, cloid)
                row_qty = max(bracket_qty, min(live_qty, self.round_size(coin, proven)))
                self.logger.critical(f"   🚨 ENTRY_SIZE_MISMATCH: live {coin} size {live_qty} > bracket {bracket_qty}")
                await log_error_to_db(self.db_pool, user_api_key, "ENTRY_SIZE_MISMATCH",
                    f"Live {coin} size {live_qty} exceeds the bracket size {bracket_qty}; row recorded at {row_qty}",
                    {"coin": coin, "bracket_qty": bracket_qty, "live_qty": live_qty, "row_qty": row_qty,
                     "sl_order_id": sl_oid})
                await notify_admin(
                    title="ENTRY_SIZE_MISMATCH (HL)",
                    details={"User": user_email, "Coin": coin, "Bracket Size": bracket_qty, "Live Size": live_qty,
                             "SL Order": sl_oid,
                             "Handling": f"Row recorded at {row_qty} (what our entry fills prove; units beyond "
                                         "that are treated as the customer's). If it exceeds the bracket size: "
                                         "GUARDIAN_MODE=enforce re-sizes the SL on its next pass; in shadow/off "
                                         "place a full-size SL on Hyperliquid now"},
                    level="error")

            # ==================== RECORD OPEN POSITION (promote the pre-row) ====================
            # QC correctness-followers-6 (CA-B7-2 on HL): the UPDATE autocommits, so the billing UPDATE gets its own
            # try - its failure must never read as a missing row (a hand-added duplicate becomes ROW_AMBIGUOUS).
            position_opened_at = datetime.utcnow()
            inserted, promote_error = False, None

            async def promote():
                async with self.db_pool.acquire() as conn:
                    return await conn.fetchval(
                        SQL_PROMOTE, row_id, str(entry_order['id']), post.get('tp_oid'),
                        sl_oid, row_qty, entry_fill_price, position_opened_at)
            try:
                # a timeout ends like any failed promotion: the row stays needs_recovery for the lane, the stop stays
                inserted = await _bounded(promote()) is not None
                if inserted:
                    self.logger.info(f"   📝 Open position recorded in database")
            except Exception as e:
                promote_error = e
                self.logger.error(f"   ⚠️ Failed to record position (trade still placed): {e}")
                await log_error_to_db(self.db_pool, user_api_key, "POSITION_RECORD_FAILED",
                    f"open_positions promotion failed: {str(e)[:200]}",
                    {"coin": coin, "sl_order_id": sl_oid, "row_id": row_id})
                await notify_admin(
                    title="POSITION_RECORD_FAILED (HL)",
                    details={"User": user_email, "Coin": coin, "Quantity": row_qty, "SL Order": sl_oid,
                             "TP Order": post.get('tp_oid'), "Error": str(e)[:300],
                             "Note": f"The position keeps its SL (and TP). Pre-entry row {row_id} stays "
                                     "needs_recovery and the recovery lane restores it to 'open' about 3 minutes "
                                     f"after the entry. Do NOT add a row; verify row {row_id} in open_positions "
                                     "before adding anything (a second active row is ROW_AMBIGUOUS and stops the "
                                     "guardian repairing it)"},
                    level="error")
            if not inserted and promote_error is None:
                raise RuntimeError('ENTRY_ROW_TAKEN: the recovery lane ended the row during the entry')

            if inserted:
                async def start_billing():
                    async with self.db_pool.acquire() as conn:
                        # Start billing cycle if not started
                        await conn.execute("""
                            UPDATE follower_users SET billing_cycle_start = $2
                            WHERE id = $1 AND billing_cycle_start IS NULL
                        """, user['id'], position_opened_at)
                try:
                    await _bounded(start_billing())
                except Exception as e:
                    self.logger.error(f"   ⚠️ billing_cycle_start UPDATE failed (the position row exists): {e}")
                    await log_error_to_db(self.db_pool, user_api_key, "BILLING_CYCLE_START_FAILED",
                        f"billing_cycle_start UPDATE failed after the open_positions write: {str(e)[:200]}",
                        {"coin": coin, "user_id": user['id']})
            stage = 'done'

            self.logger.info(f"   🎉 {user_short}: Trade executed successfully!")
            return True

        except Exception as e:
            hold.release()
            self.logger.error(f"   ❌ {user_short}: Error - {type(e).__name__}: {str(e)[:100]}")
            await log_error_to_db(self.db_pool, user_api_key, "TRADE_EXECUTION_ERROR",
                str(e)[:200], {"coin": convert_symbol_to_hl(signal.get('symbol', '')), "side": signal.get('action')})
            if stage == 'entry_sent':
                await self._post_entry_exception(user, signal, post, e)
            return False

    async def _size_t1(self, user, signal, hold, equity, meta, coin):
        """(action, quantity, leverage, entry price, stop, take profit) of the ADA entry, or False: refused."""
        user_api_key = user['api_key']
        user_short = user_api_key[:15] + "..."
        # ==================== VALIDATE SL/TP ====================
        if not signal.get('stop_loss') or not signal.get('take_profit'):
            missing = []
            if not signal.get('stop_loss'): missing.append('stop_loss')
            if not signal.get('take_profit'): missing.append('take_profit')
            self.logger.error(f"   ❌ {user_short}: Signal missing {', '.join(missing)}")
            hold.release()
            await notify_signal_invalid(signal.get('signal_id'), signal.get('symbol'), signal.get('action'), missing, f"Missing: {', '.join(missing)}")
            return False

        # Extract signal data
        action = signal['action']  # BUY or SELL
        entry_price = float(signal['entry_price'])
        stop_loss = float(signal['stop_loss'])
        take_profit = float(signal['take_profit'])
        leverage = float(signal.get('leverage', 5.0))

        # Validate values
        if stop_loss <= 0 or take_profit <= 0:
            self.logger.error(f"   ❌ {user_short}: Invalid SL ({stop_loss}) or TP ({take_profit})")
            hold.release()
            await notify_signal_invalid_values(signal.get('signal_id'), signal.get('symbol'), action, entry_price, stop_loss, take_profit, "Zero or negative")
            return False

        risk_pct = float(signal.get('risk_pct', DEFAULT_RISK_PERCENTAGE))

        # ==================== POSITION SIZING ====================
        risk_amount = equity * risk_pct
        risk_per_unit = abs(entry_price - stop_loss)

        if risk_per_unit <= 0:
            self.logger.error(f"   ❌ {user_short}: Invalid SL distance")
            hold.release()
            await notify_signal_invalid_values(signal.get('signal_id'), signal.get('symbol'), action, entry_price, stop_loss, take_profit, f"SL distance zero")
            return False

        # Position size = risk amount / risk per unit (NO leverage multiplication!)
        position_size = risk_amount / risk_per_unit
        quantity = self.round_size(coin, position_size)

        if quantity <= 0:
            self.logger.error(f"   ❌ {user_short}: Position size rounds to 0")
            return False

        position_value = quantity * entry_price

        # ==================== LEVERAGE: raised to fit the free margin, the size is never shrunk ====================
        free, max_leverage = equity.free, meta['maxLeverage']
        needed = math.ceil(position_value / free - 1e-9) if free > 0 else max_leverage + 1
        leverage = max(1, min(max(int(leverage), needed), max_leverage))
        if free <= 0 or position_value > free * leverage * (1 + 1e-9):
            hold.release()
            why = (f"A ${position_value:,.2f} position does not fit the free margin ${free:,.2f} even at "
                   f"{max_leverage}x: no entry was sent")
            await notify_admin(title="ENTRY_MARGIN_TOO_SMALL (HL)",
                               details={"User": user.get('email'), "Coin": coin, "Handling": why}, level="warning")
            await log_error_to_db(self.db_pool, user_api_key, "ENTRY_MARGIN_TOO_SMALL", why,
                {"coin": coin, "signal_id": signal.get('signal_id')})
            return False

        self.logger.info(f"   💰 Equity: ${equity:,.2f}")
        self.logger.info(f"   🎯 Risk: ${risk_amount:,.2f} ({risk_pct*100:.2f}%)")
        self.logger.info(f"   📐 Position: {quantity} {coin} @ {leverage}x leverage")
        self.logger.info(f"   💵 Position value: ${position_value:,.2f}, Margin needed: ${position_value/leverage:,.2f}")
        return action, quantity, leverage, entry_price, stop_loss, take_profit

    async def _hold_market(self, info, coins):
        """{coin: (mark, margin tiers, 24 h volume)} from one meta_and_asset_ctxs read; the metadata is read once
        more when a coin's tiers or mark are missing. None when it still cannot be told."""
        for attempt in range(2):
            try:
                if attempt:
                    await self._call(self._load_asset_meta)
                hl_rate.charge(hl_rate.W_META_AND_ASSET_CTXS, 'trading')
                meta, contexts = await self._call(info.meta_and_asset_ctxs)
                if len(meta['universe']) != len(contexts):
                    raise ValueError('asset contexts do not match the universe')
                by_coin = {asset['name']: ctx for asset, ctx in zip(meta['universe'], contexts)}
                found = {}
                for coin in coins:
                    tiers = hl_hold_size.coin_tiers(self._hl_meta, coin)
                    mark = float(by_coin[coin]['markPx'])
                    if tiers is None or not (math.isfinite(mark) and mark > 0):
                        raise ValueError(f'no margin tiers or mark for {coin}')
                    found[coin] = (mark, tiers[0], by_coin[coin].get('dayNtlVlm'))
                return found
            except Exception as e:
                self.logger.warning(f"   ⚠️ market read for {coins} failed: {type(e).__name__}: {str(e)[:150]}")
        return None

    async def _refuse_hold(self, user, signal, hold, code, why) -> bool:
        """A computed refusal of the hold margin rules: an error row and a mail, the delivery is used up."""
        hold.release()
        self.logger.warning(f"   ⏭️ {code}: {user['api_key'][:15]}...: {why}")
        await notify_admin(title=f"{code} (HL)",
                           details={"User": user.get('email'), "Signal": signal.get('signal_id'), "Handling": why},
                           level="warning")
        await self._log_error_bounded(user['api_key'], code, why, {"signal_id": signal.get('signal_id')})
        return False

    async def _size_hold(self, user, signal, hold, info, equity, slot, coin):
        """_size_t1's tuple for the BNB hold (long, stop only, sized at the mark), or False. Unknown = no entry."""
        unreadable = hl_hold_size.HOLD_INPUT_UNREADABLE
        market = await self._hold_market(info, [coin] + ([slot.coin] if slot is not None else []))
        if market is None:
            return await self._release_for_retry(user, signal, hold, unreadable, "The market could not be read")
        try:
            stop_loss = float(signal['stop_loss'])

            async def used_by_others():     # read under the entry lock: the pre-row commits before its release
                async with self.db_pool.acquire() as conn:
                    pk = await conn.fetchval('SELECT id FROM signals WHERE signal_id = $1', signal.get('signal_id'))
                    return await conn.fetchval(SQL_HOLD_USED, pk)
            used = await _bounded(used_by_others())
            others = []
            if slot is not None:
                live = abs(coin_szi(equity.state, slot.coin))
                if live:
                    mark, tiers, _ = market[slot.coin]
                    others.append(hl_hold_size.Leg(live, mark, slot.stop, slot.side, tiers))
        except Exception as e:
            return await self._release_for_retry(user, signal, hold, unreadable,
                f"The hold could not be sized ({type(e).__name__}: {str(e)[:150]})")
        mark, _, volume = market[coin]
        sized = hl_hold_size.size(float(equity), equity.free, mark, stop_loss, signal.get('hold_r_b'),
                                  signal.get('hold_n2'), self._hl_meta, volume, used, others)
        if sized.cuts:
            self.logger.info(f"   ✂️ hold size cuts: {'; '.join(sized.cuts)}")
        if sized.reason == unreadable:
            return await self._release_for_retry(user, signal, hold, unreadable, "A sizing input is unreadable")
        if not sized.ok:
            return await self._refuse_hold(user, signal, hold, sized.reason,
                f"The BNB hold is not entered at mark {mark}, stop {stop_loss}: {'; '.join(sized.cuts) or 'no cut'}")
        quantity = float(sized.qty)
        self.logger.info(f"   📐 Hold: {quantity} {coin} @ {sized.leverage}x, mark {mark}, stop {stop_loss}")
        return 'BUY', quantity, sized.leverage, mark, stop_loss, None

    async def _stress_ok(self, user, signal, hold, info, equity, slot, coin, action, quantity, sl_price) -> bool:
        """An ADA entry beside an open hold on the cross account: after BOTH stops the account must still carry both."""
        why = "No stop is recorded on the open BNB hold"
        if slot.stop is not None:
            market = await self._hold_market(info, [coin, slot.coin])
            try:
                if market is None:
                    raise ValueError('the market could not be read')
                legs = [hl_hold_size.Leg(quantity, market[coin][0], sl_price, 1 if action.upper() == 'BUY' else -1,
                                         market[coin][1])]
                live = abs(coin_szi(equity.state, slot.coin))
                if live:
                    legs.append(hl_hold_size.Leg(live, market[slot.coin][0], slot.stop, slot.side,
                                                 market[slot.coin][1]))
            except Exception as e:
                await self._release_for_retry(user, signal, hold, hl_hold_size.HOLD_INPUT_UNREADABLE,
                    f"The margin beside the open hold could not be checked ({type(e).__name__}: {str(e)[:150]})")
                return False
            if hl_hold_size.two_stop_ok(float(equity), legs):
                return True
            why = "After both stops the account would not carry its maintenance margin 1.25 times"
        await self._refuse_hold(user, signal, hold, 'ENTRY_MARGIN_STRESS', f"{why}: no ADA entry was sent")
        return False

    async def _write_pre_row(self, user, signal, coin, side, qty, leverage, entry_px, tp_price, sl_price,
                             kind='t1'):
        """(row_id, None), (None, blocking row) or (None, {'master_closed': True}: the master already closed this
        trade). Raises when the row may not exist: the caller sends no entry.
        One attempt, never retried: a retry after a lost commit reply would create two active rows. A blocker of
        another signal releases the delivery in the same transaction (blocker['released']): 'not yet', not lost."""
        async with self.db_pool.acquire() as conn:
            # read committed: the blocker read must see rows committed while this one waited for the lock
            async with conn.transaction(isolation='read_committed'):
                await conn.execute(SQL_SET_IDLE_TIMEOUT)
                await conn.execute(SQL_SET_LOCK_TIMEOUT)
                await conn.execute(SQL_ENTRY_LOCK, user['id'])
                sig_id = await conn.fetchval('SELECT id FROM signals WHERE signal_id = $1', signal.get('signal_id'))
                if sig_id is not None and await conn.fetchval(SQL_MASTER_CLOSED, sig_id) is not None:
                    return None, {'master_closed': True}
                blocker = await conn.fetchrow(SQL_ENTRY_BLOCKER, user['id'], sig_id, coin)
                if blocker is not None:
                    blocker = dict(blocker)
                    same_signal = sig_id is not None and blocker.get('signal_id') == sig_id
                    blocker['released'] = bool(signal.get('delivery_id')) and not same_signal
                    if blocker['released']:
                        await conn.execute(SQL_ACK_RELEASE, signal['delivery_id'])
                    return None, blocker
                if signal.get('delivery_id') and await conn.fetchval(SQL_ACK_TOUCH, signal['delivery_id']) is None:
                    raise RuntimeError('delivery missing or no longer acknowledged')
                if kind == 'hold':
                    row_id = await conn.fetchval(SQL_PRE_ROW_HOLD, user['id'], sig_id, signal['symbol'], coin, side,
                                                 qty, leverage, entry_px, sl_price)
                else:
                    row_id = await conn.fetchval(SQL_PRE_ROW, user['id'], sig_id, signal['symbol'], coin, side, qty,
                                                 leverage, entry_px, tp_price, sl_price)
                if row_id is None:
                    raise RuntimeError('pre-row INSERT returned no id')
        return row_id, None

    async def _report_open_orders(self, user, signal, reason):
        """A delivery used up because orders rest on the account: an error row and one mail."""
        now = _mono()
        key = ('orders', signal.get('delivery_id') or (user['id'], signal.get('signal_id')))
        self._refused = {k: t for k, t in self._refused.items() if now - t < WAIT_ALARM_KEEP_S}
        if key in self._refused:
            return
        self._refused[key] = now
        why = f"{reason}: no entry was sent and this delivery is not retried"
        await notify_admin(title="ENTRY_BLOCKED_OPEN_ORDERS (HL)",
                           details={"User": user.get('email'), "Signal": signal.get('signal_id'), "Handling": why},
                           level="warning")
        await self._log_error_bounded(user['api_key'], "ENTRY_BLOCKED_OPEN_ORDERS", why,
                                      {"signal_id": signal.get('signal_id')})

    async def _report_blocked_entry(self, user, signal, coin, blocker):
        """A released delivery: ENTRY_WAITING_FOR_ROW once per delivery per process. Otherwise (the same signal,
        or nothing to release): ENTRY_BLOCKED_ACTIVE_ROW. No order was sent either way."""
        if blocker.get('released'):
            now = _mono()
            self._waiting_alarmed = {d: t for d, t in self._waiting_alarmed.items() if now - t < WAIT_ALARM_KEEP_S}
            if signal['delivery_id'] in self._waiting_alarmed:
                return
            self._waiting_alarmed[signal['delivery_id']] = now
            code = "ENTRY_WAITING_FOR_ROW"
            handling = "No order sent; the entry is retried until the signal is 15 minutes old"
        else:
            code = "ENTRY_BLOCKED_ACTIVE_ROW"
            handling = "No order sent; this delivery is not retried"
        self.logger.warning(f"   ⏭️ {code}: row {blocker['id']} ({blocker['status']}) on {coin} - {handling}")
        await log_error_to_db(self.db_pool, user['api_key'], code,
            f"Row {blocker['id']} ({blocker['status']}) blocks the {coin} entry. {handling}",
            {"coin": coin, "row_id": blocker['id'], "status": blocker['status'],
             "signal_id": signal.get('signal_id')})
        await notify_admin(
            title=f"{code} (HL)",
            details={"User": user.get('email'), "Coin": coin, "Row": blocker['id'], "Status": blocker['status'],
                     "Handling": handling},
            level="warning")

    async def _mark_not_entered(self, row_id):
        """End a pre-row this process knows never entered (idempotent, 3 attempts). Never raises: if all fail,
        the recovery lane ends the row once the coin is flat."""
        for attempt in range(3):
            if attempt:
                await asyncio.sleep(1)
            async def end_row():
                async with self.db_pool.acquire() as conn:
                    await conn.execute(SQL_NOT_ENTERED, row_id)
            try:
                await _bounded(end_row())
                return
            except Exception as e:
                error = e
        self.logger.error(f"   ❌ Pre-entry row {row_id} could not be marked not-entered: {error}")

    async def _log_unexpected_status(self, user_api_key: str, leg: str, coin: str, order: Optional[Dict]):
        """QC voice-19: an 'ok' envelope with unexpected statuses (order_utils also e-mails HL_UNEXPECTED_STATUS)
        gets an error_logs row, so the weekly review finds it."""
        if (order or {}).get('unexpected'):
            await log_error_to_db(self.db_pool, user_api_key, "HL_UNEXPECTED_STATUS",
                f"{leg} returned ok with unexpected statuses; looked up by client order id",
                {"coin": coin, "leg": leg})

    def _set_leverage(self, exchange, leverage: int, coin: str):
        """In a thread: update_leverage under the Exchange's signing lock."""
        with hl_orders.exchange_lock(exchange):
            hl_rate.charge(hl_rate.W_ACTION, 'trading')
            return exchange.update_leverage(leverage, coin, is_cross=True)

    def _entry_shot(self, info, exchange, wallet_address, coin, is_buy, quantity, sl_price, tp_price, cloid, t_pre,
                    slot=None, min_price=None, pooled=None):
        """
        One thread job, no await inside: fresh flat read (unified: and balance, pooled = (sized equity, margin
        needed)) -> live mid -> past-SL/TP check -> start limit (checked
        right before the submit) -> submit. Returns ('sent', SubmitResult) or (error code, why) with nothing sent.
        No DB, mail or retry here.
        """
        try:
            hl_rate.charge(hl_rate.W_USER_STATE, 'trading')
            state = info.user_state(wallet_address)
            if _foreign_positions(state, slot):
                return 'ENTRY_RECHECK_SKIPPED', 'a position appeared after the dedup check'
        except Exception as e:
            return 'ENTRY_RECHECK_SKIPPED', ReadFailed(f'position re-read failed: {str(e)[:150]}')
        if pooled is not None:     # the flat re-read cannot see other dexes or spent USDC
            try:
                hl_rate.charge(hl_account.W_SPOT_STATE, 'trading')
                now = hl_account.unified_balance(state, info.spot_user_state(wallet_address))
            except hl_account.SharedMargin as e:
                return 'ENTRY_SHARED_MARGIN', str(e)
            except Exception as e:
                return 'ENTRY_RECHECK_SKIPPED', ReadFailed(f'balance re-read failed: {str(e)[:150]}')
            sized_equity, margin = pooled
            if now.equity < 0.98 * sized_equity or now.free < margin:
                return 'ENTRY_RECHECK_SKIPPED', ReadFailed('the balance fell since sizing')
        try:
            hl_rate.charge(hl_rate.W_ALL_MIDS, 'trading')
            live_price = float(info.all_mids().get(coin, 0))
        except Exception as e:
            return 'ENTRY_NO_PRICE', ReadFailed(f'live price read failed: {str(e)[:150]} - not entered')
        if not live_price > 0:
            return 'ENTRY_NO_PRICE', ReadFailed(f'no live price for {coin} - not entered')
        if tp_price is None:       # a hold has no TP
            inside = sl_price < live_price if is_buy else live_price < sl_price
        else:
            inside = sl_price < live_price < tp_price if is_buy else tp_price < live_price < sl_price
        if not inside or (min_price is not None and not live_price > min_price):
            return ('ENTRY_PRICE_PAST_LEVEL',
                    f"live price {live_price} is at or past the SL {sl_price} or the TP {tp_price} - not entered")
        slippage_mult = 1 + (SLIPPAGE_BPS / 10000) if is_buy else 1 - (SLIPPAGE_BPS / 10000)
        limit_price = self.round_price(live_price * slippage_mult)
        if _mono() - t_pre > ENTRY_START_MAX_S:
            return ('ENTRY_START_TOO_LATE',
                    f"the entry could not start within {int(ENTRY_START_MAX_S)} s of the pre-entry row - not entered")
        return 'sent', hl_orders.submit(exchange, coin, is_buy, quantity, limit_price, {"limit": {"tif": "Ioc"}},
                                        False, cloid, clock=ou._wall)

    async def _report_not_sent(self, user, signal, coin, action, row_id, code, why):
        """The shot refused to send: an error row, and a mail for the two that need a person's eye."""
        self.logger.warning(f"   ⏭️ {code}: {user['api_key'][:15]}...: {why}")
        await log_error_to_db(self.db_pool, user['api_key'], code, why,
            {"coin": coin, "row_id": row_id, "signal_id": signal.get('signal_id')})
        level = {'ENTRY_START_TOO_LATE': 'error', 'ENTRY_PRICE_PAST_LEVEL': 'warning',
                 'ENTRY_SHARED_MARGIN': 'warning'}.get(code)
        if level:
            await notify_admin(
                title=f"{code} (HL)",
                details={"User": user.get('email'), "Coin": coin, "Side": action, "Row": row_id, "Handling": why},
                level=level)

    async def _settle_entry(self, info, wallet_address: str, coin: str, is_buy: bool, quantity: float, sent):
        """
        An entry whose outcome is unknown (never re-sent): orderStatus by cloid and user_state once a second until
        expiry + 10 s. ('filled', entry_order) | ('not_entered', why) | ('unknown', entry_order).
        orderStatus decides when it answers; a position on our side counts as our fill only while it cannot.
        """
        oid = None
        for _ in range(ENTRY_UNKNOWN_MAX_POLLS):
            await asyncio.sleep(ou.RESOLVE_POLL_S)
            found = await ou.resolve_call(info, wallet_address, sent.cloid, sent.expires_at_ms, executor=self._pool)
            oid = found.oid or oid
            if found.state == hl_orders.State.ABSENT:
                return 'not_entered', 'it never landed'
            if found.state == hl_orders.State.KNOWN and found.filled_sz > 0:
                return 'filled', {'id': str(found.oid), 'avgPx': found.avg_px, 'totalSz': found.filled_sz}
            if found.state == hl_orders.State.KNOWN and found.status != 'open':
                return 'not_entered', f'status {found.status}, nothing filled'
            # 'unknownOid' is HL saying our order is not there (yet): then a position is not evidence of it
            if (found.state == hl_orders.State.UNKNOWN and not found.unknown_oid
                    and not str(found.status).lower().endswith('rejected')):
                try:
                    hl_rate.charge(hl_rate.W_USER_STATE, 'trading')
                    state = await self._call(info.user_state, wallet_address)
                    szi = coin_szi(state, coin)
                    if (szi > 0) if is_buy else (szi < 0):
                        return 'filled', {'id': str(oid or 'unknown-after-exception'),
                                          'avgPx': coin_entry_px(state, coin), 'totalSz': min(abs(szi), quantity)}
                except Exception as e:
                    self.logger.warning(f"   ⚠️ Fill confirmation read failed: {e}")
            if ou._wall() * 1000 > sent.expires_at_ms + ou.RESOLVE_PAST_EXPIRY_MS:
                break
        return 'unknown', {'id': str(oid or 'unknown-after-exception')}

    async def _live_size_above_bracket(self, info, wallet_address: str, coin: str, is_buy: bool,
                                       bracket_qty: float) -> Optional[float]:
        """QC money-followers-2: one user_state read once the bracket rests. The live |szi| when it exceeds
        bracket_qty by more than half a lot (the row must then carry the live size, or select_row calls it
        ROW_AMBIGUOUS and the guardian never repairs it); None otherwise or on a failed read."""
        try:
            hl_rate.charge(hl_rate.W_USER_STATE, 'trading')
            state = await self._call(info.user_state, wallet_address)
            szi = coin_szi(state, coin)
        except Exception as e:
            self.logger.warning(f"   ⚠️ Post-bracket size check read failed: {e}")
            return None
        live = abs(szi) if ((szi > 0) if is_buy else (szi < 0)) else 0.0
        lot = 10 ** -int(self.asset_meta.get(coin, {}).get('szDecimals', 2))
        return live if live > bracket_qty + lot / 2 else None

    async def _proven_entry_size(self, info, wallet_address: str, cloid: str) -> float:
        """What the fills show OUR entry order (by its client order id) traded; 0 when that cannot be read."""
        try:
            found = await ou.resolve_call(info, wallet_address, cloid, None, executor=self._pool)
        except Exception as e:
            self.logger.warning(f"   ⚠️ Entry fills read failed: {e}")
            return 0.0
        return found.filled_sz if found.state == hl_orders.State.KNOWN else 0.0

    async def _confirm_entry_fill(self, info, wallet_address: str, coin: str, is_buy: bool, entry_order: Dict):
        """
        C40.2: (bracket_qty, entry_px). totalSz > 0 -> round_size(totalSz). Otherwise poll user_state every
        ENTRY_CONFIRM_POLL_S for up to ENTRY_CONFIRM_TIMEOUT_S for a correctly signed szi. (None, None) when
        still unconfirmed.
        """
        total_sz = float(entry_order.get('totalSz') or 0)
        if total_sz > 0:
            return self.round_size(coin, total_sz), None
        polls = max(1, int(round(self.ENTRY_CONFIRM_TIMEOUT_S / self.ENTRY_CONFIRM_POLL_S)))
        for i in range(polls):
            if i:
                await asyncio.sleep(self.ENTRY_CONFIRM_POLL_S)
            try:
                hl_rate.charge(hl_rate.W_USER_STATE, 'trading')
                state = await self._call(info.user_state, wallet_address)
                szi = coin_szi(state, coin)
                if (szi > 0) if is_buy else (szi < 0):
                    return self.round_size(coin, abs(szi)), coin_entry_px(state, coin)
            except Exception as e:
                self.logger.warning(f"   ⚠️ Fill confirmation read {i + 1}/{polls} failed: {e}")
        return None, None

    async def _verified_flat(self, info, wallet_address: str, coin: str) -> bool:
        """Two symbol-matched user_state reads VERIFY_FLAT_GAP_S apart, both flat. Any read error -> False."""
        for i in range(2):
            if i:
                await asyncio.sleep(self.VERIFY_FLAT_GAP_S)
            try:
                hl_rate.charge(hl_rate.W_USER_STATE, 'trading')
                state = await self._call(info.user_state, wallet_address)
                if coin_szi(state, coin) != 0:
                    return False
            except Exception:
                return False
        return True

    async def _record_unprotected_position(self, user, signal, coin, side, qty, leverage, entry_order_id,
                                           entry_fill_price, sl_order_id=None, tp_order_id=None, reason='', *,
                                           row_id):
        """R3-H1: the pre-row updated with the qty and every known service leg id (it already carries the signal
        levels). No INSERT fallback. True once written; False after NEEDS_RECOVERY_RECORD_FAILED (QC voice-11)."""
        async def recover():     # a timeout: the pre-row stands, the lane owns it (as for any failed update)
            async with self.db_pool.acquire() as conn:
                return await conn.fetchval(SQL_RECOVER, row_id, follower_guard.real_oid(entry_order_id), tp_order_id,
                                           sl_order_id, qty, entry_fill_price)
        try:
            if await _bounded(recover()) is None:
                raise RuntimeError('recovery row %s not found' % row_id)
            await log_error_to_db(self.db_pool, user['api_key'], 'NEEDS_RECOVERY_RECORDED', reason, {'coin': coin})
            await notify_admin(title='Position recorded for guardian recovery (HL)', details={'User': user.get('email'), 'Coin': coin, 'Reason': reason}, level='error')
            return True
        except Exception as e:
            self.logger.critical(f'   ❌ needs_recovery UPDATE failed: {e}')
            await notify_admin(title='NEEDS_RECOVERY_RECORD_FAILED (HL)', details={'User': user.get('email'), 'Coin': coin, 'Reason': reason, 'Error': str(e)[:300], 'Handling': f'recovery row {row_id} could not be updated; the pre-entry row still stands and the recovery lane acts on it about 3 minutes after the entry'}, level='error')
            return False

    async def _post_entry_exception(self, user, signal, post, err):
        """
        R3-H1: an exception after the IOC returned an order. Coin open or unknown -> the pre-row stays
        needs_recovery with the known leg ids; verified flat (two reads 2 s apart) -> cancel the known service legs
        (the pre-row is left for the lane to end), and a failed cancel -> the row carries the leftover ids.
        """
        reason = f"POST_ENTRY_EXCEPTION:{type(err).__name__}"
        try:
            coin = post['coin']
            self.logger.critical(f"   🚨 {reason} after the entry was sent ({coin}): {str(err)[:200]}")
            await log_error_to_db(self.db_pool, user['api_key'], 'POST_ENTRY_EXCEPTION', f"{reason}: {str(err)[:300]}", {'coin': coin})
            await notify_admin(title='POST_ENTRY_EXCEPTION (HL)', details={'User': user.get('email'), 'Coin': coin, 'Error': f"{reason}: {str(err)[:300]}"}, level='error')
            args = (user, signal, coin, post['side'], post['qty'], post['leverage'], post['entry_order_id'], post.get('entry_fill_price'))
            if not await self._verified_flat(post['info'], post['wallet'], coin):
                await self._record_unprotected_position(*args, sl_order_id=post.get('sl_oid'), tp_order_id=post.get('tp_oid'), reason=reason, row_id=post['row_id'])
                return
            leftover = {}
            for key, label in (('sl_oid', 'SL'), ('tp_oid', 'TP')):
                oid = post.get(key)
                if oid and not await cancel_order_verified(post['exchange'], coin, oid, f'{label} after a post-entry exception'):
                    leftover[key] = oid
            if leftover:
                await self._record_unprotected_position(*args, sl_order_id=leftover.get('sl_oid'), tp_order_id=leftover.get('tp_oid'), reason='POST_ENTRY_EXCEPTION_LEFTOVER', row_id=post['row_id'])
        except Exception as e:
            self.logger.critical(f"   ❌ post-entry recovery handling failed: {e}")
            await notify_admin(title='POST_ENTRY_EXCEPTION handling failed (HL)', details={'User': user.get('email'), 'Error': str(e)[:300], 'Original': str(err)[:300]}, level='error')

    async def _emergency_close_position(
        self, exchange, info, wallet_address, coin, is_buy_to_close, quantity,
        user_email, user_api_key, entry_order_id, reason, sl_placed=False, position_id=0, user_id=None
    ) -> bool:
        """
        Emergency reduce-only close when a bracket leg cannot be placed.
        C41: verified by an IOC 'filled' status AND a flat user_state re-read (hl_close_with_verification).
        Returns True only when the coin is verified flat (the pre-row is then left for the lane to end); the caller
        records needs_recovery on it otherwise.
        """
        self.logger.critical(f"   🚨🚨🚨 EMERGENCY CLOSE TRIGGERED 🚨🚨🚨")
        self.logger.critical(f"   Reason: {reason}")

        # The ladder and its count are one retained task: a cancelled caller must not lose what the order thread
        # still sells (CancelledError is not an Exception, the ladder would leave nothing counted)
        task = asyncio.ensure_future(self._sell_and_count(
            exchange, info, wallet_address, coin, is_buy_to_close, quantity, position_id, user_id, user_api_key))
        _ENTRY_SALES.add(task)
        task.add_done_callback(_entry_sale_done)
        close_success, close_order_id = await asyncio.shield(task)
        if close_success:
            self.logger.critical(f"   ✅ EMERGENCY CLOSE VERIFIED (filled + flat): {close_order_id}")
        else:
            self.logger.critical(f"   ❌❌❌ EMERGENCY CLOSE FAILED ❌❌❌")
            self.logger.critical(f"   🚨 MANUAL INTERVENTION REQUIRED!")

        await notify_bracket_incomplete(
            user_email=user_email, user_api_key=user_api_key,
            coin=coin, entry_order_id=entry_order_id,
            tp_placed=False, sl_placed=sl_placed,
            error=f"{reason} - Emergency close {'SUCCESSFUL' if close_success else 'FAILED'}",
            close_verified=bool(close_success)
        )

        await log_error_to_db(self.db_pool, user_api_key, "EMERGENCY_CLOSE",
            f"{reason}. Close: {'OK' if close_success else 'FAILED'}",
            {"coin": coin, "entry_order_id": entry_order_id, "close_success": close_success})
        if not close_success:
            await log_error_to_db(self.db_pool, user_api_key, "EMERGENCY_CLOSE_FAILED",
                f"{reason}: the verified close failed; the position may still be open",
                {"coin": coin, "entry_order_id": entry_order_id})
        return close_success

    async def _sell_and_count(self, exchange, info, wallet_address, coin, is_buy_to_close, quantity, position_id,
                              user_id, user_api_key):
        """The emergency ladder, then its proven fills on the row; the user stays in flight until both are done."""
        tok = None if user_id is None else follower_guard.mark(user_id)
        outcome = {'filled': 0.0, 'unproven': False}
        try:
            try:
                return await hl_close_with_verification(
                    exchange, info, wallet_address, coin, is_buy_to_close, quantity, self.round_price,
                    source='trading', position_id=position_id, outcome=outcome)
            finally:
                if position_id:
                    await self._count_entry_sale(position_id, outcome, user_api_key)
        finally:
            if tok is not None:
                follower_guard.clear(user_id, tok)

    async def _count_entry_sale(self, row_id, outcome, user_api_key='system'):
        """What was proven sold goes on the row; what cannot be told holds the row (guardian and CLOSE job then sell
        nothing for it). A failed write is kept for the guardian's _retry_sold. Never raises."""
        if outcome['unproven']:
            hold_sale(row_id)
        if not outcome['filled'] > 0:
            return
        total = round(outcome['filled'], 8)

        async def write():
            async with self.db_pool.acquire() as conn:
                await conn.execute(SQL_ENTRY_SOLD, row_id, Decimal(repr(total)))
        try:
            await _bounded(write())
        except Exception as e:
            hold_sale(row_id, total)
            why = (f"{total} was sold for row {row_id} but the row could not be written ({type(e).__name__}): "
                   "retried by the guardian; nothing more is sold for the row until then")
            self.logger.critical(f"   🚨 SALE_NOT_COUNTED: {why}")
            try:
                await notify_admin(title="SALE_NOT_COUNTED (HL)", details={"Row": row_id, "Handling": why},
                                   level="error")
                await self._log_error_bounded(user_api_key, "SALE_NOT_COUNTED", why, {"row_id": row_id})
            except Exception as alarm_error:
                self.logger.error(f"   ⚠️ SALE_NOT_COUNTED alarm failed: {repr(alarm_error)[:200]}")

    # ==================== T1 CLOSE: master time-exit close jobs (spec 19.6 / 19.7) ====================

    async def process_close_jobs(self) -> int:
        """Run every pending/deferred close job once, in 25-job gather batches. Returns the number of jobs run;
        0 while CLOSE_JOBS_ENABLED=0 (the endpoint still records closes and jobs; a job older than 24 h from
        created_at expires, with CLOSE_JOB_EXPIRED, on the first cycle after the switch is back on)."""
        flags = close_flags()
        if not getattr(self, '_close_config_logged', False):
            self._close_config_logged = True
            close_event_log().emit('CLOSE_CONFIG', **flags)
        if not flags['CLOSE_JOBS_ENABLED']:
            await self._report_late_hold_closes()
            return 0
        try:
            async with self.db_pool.acquire() as conn:
                swept = str(await conn.execute(SQL_LATE_CLOSE_SWEEP)).split()[-1]     # 'INSERT 0 <n>'
            if swept.isdigit() and int(swept) > 0:
                why = f'{swept} position(s) of already-closed trades got a close job'
                self.logger.warning(f"   ⚠️ LATE_ENTRY_AFTER_CLOSE: {why}")
                await self._log_error_bounded("system", "LATE_ENTRY_AFTER_CLOSE", why, {"count": int(swept)})
        except Exception as e:
            self.logger.error(f"❌ late CLOSE sweep failed: {type(e).__name__}: {str(e)[:200]}")
            close_event_log().emit('CLOSE_SWEEP_FAILED', severity='error', error=repr(e)[:300])
        try:      # pending_cloid stays on a re-armed job: the retry settles it first, so it cannot oversell
            async with self.db_pool.acquire() as conn:
                for r in await conn.fetch(SQL_CLOSE_REARM):
                    self.logger.warning(f"   🔁 CLOSE job of hold row {r['position_id']} armed again")
        except Exception as e:
            self.logger.error(f"❌ hold CLOSE re-arm failed: {type(e).__name__}: {str(e)[:200]}")
        async with self.db_pool.acquire() as conn:
            jobs = [dict(r) for r in await conn.fetch(SQL_CLOSE_JOBS)]
        # One user's jobs (ADA and the BNB hold) run one after the other: run at once, the older takes the user's
        # in-flight token and, stuck, would keep the other coin's CLOSE waiting for up to 24 h
        by_user = {}
        for job in jobs:
            by_user.setdefault(job['user_id'], []).append(job)

        async def in_order(own_jobs):
            for job in own_jobs:
                try:
                    await self.execute_close(job, flags)
                except Exception as e:
                    self.logger.error(f"❌ CLOSE job {job.get('position_id')} raised: {type(e).__name__}: {e}")
        groups = list(by_user.values())
        for i in range(0, len(groups), CLOSE_BATCH_SIZE):
            await asyncio.gather(*[in_order(g) for g in groups[i:i + CLOSE_BATCH_SIZE]], return_exceptions=True)
        await self._report_late_hold_closes()
        return len(jobs)

    async def _report_late_hold_closes(self):
        """A hold still open an hour after its CLOSE arrived: critical, once a day per row. Never raises."""
        try:
            async with self.db_pool.acquire() as conn:
                rows = [dict(r) for r in await conn.fetch(SQL_HOLD_CLOSE_LATE)]
            for r in rows:
                now = _mono()
                if r['id'] in self._late_alarmed and now - self._late_alarmed[r['id']] < HOLD_LATE_ALARM_EVERY_S:
                    continue
                self._late_alarmed[r['id']] = now
                why = (f"The leader closed the BNB hold over an hour ago and row {r['id']} is still open: check the "
                       "account")
                self.logger.critical(f"🚨 HOLD_CLOSE_NOT_DONE: {why}")
                await notify_admin(title="HOLD_CLOSE_NOT_DONE (HL)",
                                   details={"User": r.get('email'), "Position": r['id'], "Handling": why},
                                   level="error")
                await self._log_error_bounded(r.get('api_key') or 'system', "HOLD_CLOSE_NOT_DONE", why,
                                              {"position_id": r['id'], "master_trade_id": r['master_trade_id']})
        except Exception as e:
            self.logger.error(f"❌ late hold CLOSE report failed: {type(e).__name__}: {str(e)[:200]}")

    async def execute_close(self, job: Dict, flags: Optional[Dict] = None) -> str:
        """One close job: 24 h expiry, the inactive-user policy, then the money-safety steps of 19.7 under the
        user's in-flight token (a user already in flight is skipped and retried next cycle). Never raises;
        returns the job's resulting status ('busy' / 'error' leave it unchanged)."""
        flags = flags or close_flags()
        uid, pid, mid = job['user_id'], job['position_id'], job['master_trade_id']
        try:
            age = float(job.get('age_s') or 0)
            if job.get('pending_cloid'):        # ATTACK 1: before anything else, settle the order already sent
                if follower_guard.is_inflight(uid):
                    return 'busy'
                tok = follower_guard.mark(uid)
                try:
                    settled = await self._resolve_pending_close(job)
                finally:
                    follower_guard.clear(uid, tok)
                if not settled and age <= close_guard.CLOSE_JOB_MAX_AGE_S:
                    return await self._close_unresolved(job)
            if age > close_guard.CLOSE_JOB_MAX_AGE_S:
                await self._close_alarm(job, close_guard.EV_JOB_EXPIRED,
                                        f"close job not done after {age / 3600:.1f} h; the position keeps its SL/TP",
                                        age_s=round(age))
                await self._close_job_set(job, 'expired', job.get('attempts') or 0, 'expired after 24 h')
                return 'expired'
            if flags.get('CLOSE_SKIP_INACTIVE_USERS') and not close_user_active(job):
                await self._close_alarm(job, close_guard.EV_JOB_SKIPPED,
                                        'inactive user skipped (CLOSE_SKIP_INACTIVE_USERS=1): the position keeps its '
                                        'SL/TP', severity='warn', reason='inactive_user')
                await self._close_job_set(job, 'skipped', job.get('attempts') or 0, 'inactive user')
                return 'skipped'
            if follower_guard.is_inflight(uid):
                close_event_log().emit(close_guard.EV_JOB_SKIPPED, master_trade_id=mid, position_id=pid, user_id=uid,
                                       reason='user_in_flight')
                return 'busy'
            tok = follower_guard.mark(uid)          # the guardian and the entry path treat the user as busy
            try:
                await self._close_job_start(job)
                return await self._execute_close_body(job)
            finally:
                follower_guard.clear(uid, tok)
        except Exception as e:
            self.logger.error(f"❌ CLOSE job {pid} ({mid}) raised: {type(e).__name__}: {str(e)[:200]}")
            close_event_log().emit('CLOSE_JOB_EXCEPTION', severity='error', master_trade_id=mid, position_id=pid,
                                   user_id=uid, error=repr(e)[:300])
            error = f'exception: {type(e).__name__}: {str(e)[:200]}'
            sent = getattr(job.get('meter'), 'sent', 0)       # attempts count only closes that were really sent
            await self._close_waiting(job, 'CLOSE_JOB_EXCEPTION', error)
            await self._close_job_set(job, job.get('job_status') or 'pending',
                                      int(job.get('attempts') or 0) + (1 if sent else 0), error)
            return 'error'

    async def _resolve_pending_close(self, job: Dict) -> bool:
        """Settle the close order an earlier attempt committed on the job: its fill is added to close_fill_qty and
        the job is cleared in one transaction. False while it cannot be proven (then nothing is sent)."""
        cloid = job['pending_cloid']
        parts = hl_orders.parse_cloid(cloid)
        user = {'id': job['user_id'], 'api_key': job.get('api_key') or '', 'email': job.get('email'),
                'hl_private_key_encrypted': job.get('hl_private_key_encrypted'),
                'hl_wallet_address': job.get('hl_wallet_address')}
        try:
            info, _, wallet = await self._call(self.get_or_create_exchange, user)
            # the cloid's sequence is the time it was made; _submit_rung sends it within CLOSE_SEND_MAX_MS
            expires = parts.sequence + CLOSE_SEND_MAX_MS + hl_orders.EXPIRES_IN_MS
            found = await ou.resolve_call(info, wallet, cloid, expires, executor=self._pool)
            if found.state == hl_orders.State.ABSENT:
                filled = 0.0
            elif found.state == hl_orders.State.KNOWN and found.status != 'open':
                filled = found.filled_sz
            else:
                return False
            await record_close_fill(self.db_pool, job['position_id'], cloid, filled)
        except Exception as e:
            self.logger.critical(f"   🚨 CLOSE pending order of row {job['position_id']} not settled: {e}")
            return False
        job['pending_cloid'], job['resolved_close'] = None, True
        self._close_step(job, 'resolve_pending', cloid=cloid, filled=filled)
        return True

    async def _close_job_start(self, job: Dict):
        """Other containers cannot see the in-flight token: a cleared last_error says an attempt is running
        (position_guardian SQL_CLOSE_BUSY). A failed write costs only that: the attempt runs anyway."""
        try:
            async with self.db_pool.acquire() as conn:
                await conn.execute(SQL_CLOSE_JOB_START, job['position_id'])
        except Exception as e:
            self.logger.error(f"❌ close_jobs start mark failed for row {job['position_id']}: {e}")

    async def _close_unresolved(self, job: Dict) -> str:
        """A sent close order with no proven outcome: the job waits, nothing is sent, no attempt is used up."""
        status = job.get('job_status') or 'pending'
        first = job['position_id'] not in self._unresolved_alarmed
        if first:
            self._unresolved_alarmed.add(job['position_id'])
            message = ('a close order was sent and its outcome cannot be read yet: nothing more is sent until it '
                       'is known; this job does not cancel the SL (not checked that one rests)')
            await self._close_alarm(job, 'CLOSE_ORDER_UNRESOLVED', message, severity='critical')
            await notify_admin(title="CLOSE_ORDER_UNRESOLVED (HL)",
                               details={'User': job.get('email'), 'Position': job['position_id'], 'Detail': message},
                               level='error')
        await self._close_job_set(job, status, int(job.get('attempts') or 0), 'close order unresolved')
        return status

    async def _execute_close_body(self, job: Dict) -> str:
        """19.7: re-read the row -> read the venue -> cancel the TP by id -> re-read -> exit_hint='TIME' -> reduce-only
        close of min(venue, row remainder) -> verify flat -> record the fill -> cancel the SL by id. The SL stays
        live until the position is verified flat (I3); a read error never acts (I8)."""
        side = job.get('payload_side')
        attempts = int(job.get('attempts') or 0)
        async with self.db_pool.acquire() as conn:
            row = await conn.fetchrow(SQL_CLOSE_ROW, job['position_id'])
        row = dict(row) if row is not None else None
        if row is None:
            self._close_step(job, 'row', detail='row not found')
            await self._close_job_set(job, 'done', attempts, 'row not found')
            return 'done'
        pre = close_guard.plan_close_step(row, bg.UNKNOWN, side, lot=1)
        if pre.code == close_guard.DONE_ROW_INACTIVE:
            self._close_step(job, 'row', **pre.as_log())
            await self._close_job_set(job, 'done', attempts, None)
            return 'done'
        if pre.code == close_guard.DEFER_RECOVERY:
            if job.get('job_status') != 'deferred':
                self._close_step(job, 'row', **pre.as_log())
                await self._close_job_set(job, 'deferred', attempts, 'needs_recovery: the recovery lane owns it')
            return 'deferred'

        coin = row.get('hl_coin') or convert_symbol_to_hl(row.get('symbol') or '')
        payload_symbol = job.get('payload_symbol')
        if payload_symbol and coin not in _payload_coins(payload_symbol):     # second lock: never another coin
            why = f'FAIL_SYMBOL_MISMATCH: the CLOSE names {str(payload_symbol)[:30]}, the row holds {coin}'
            await self._close_alarm(job, close_guard.EV_JOB_FAILED, f'no order sent: {why}', severity='critical')
            await self._close_job_set(job, 'failed', attempts, why)
            return 'failed'
        hold = _is_hold_row(row)       # a hold has no TP or time limit: a 'flat' read alone never ends its job
        lot = await self._call(self._close_lot, coin)
        if lot is None:
            return await self._close_blocked(job, attempts, f'no asset metadata for {coin}')
        user = {'id': job['user_id'], 'api_key': job.get('api_key') or '', 'email': job.get('email'),
                'hl_private_key_encrypted': job.get('hl_private_key_encrypted'),
                'hl_wallet_address': job.get('hl_wallet_address')}
        try:
            info, exchange, wallet = await self._call(self.get_or_create_exchange, user)
        except KeyMissing as e:
            await self._close_alarm(job, close_guard.EV_JOB_FAILED,
                                    f'credentials unusable ({type(e).__name__}): no order sent, the position keeps its '
                                    f'SL/TP')
            await self._close_job_set(job, 'failed', attempts, f'credentials unusable: {type(e).__name__}')
            return 'failed'
        except Exception as e:
            # an outage, or a stored key we cannot read: retried until the job is 24 h old. The attempt budget is for closes
            # that were sent and left a position, so it is not spent here
            error = f'exchange client not built: {type(e).__name__}: {str(e)[:150]}'
            if job['position_id'] not in self._client_alarmed:
                self._client_alarmed.add(job['position_id'])
                await self._close_alarm(job, 'CLOSE_CLIENT_UNAVAILABLE', error, severity='critical')
                await notify_admin(title="CLOSE_CLIENT_UNAVAILABLE (HL)",
                                   details={'User': job.get('email'), 'Position': job['position_id'],
                                            'Detail': error + '; retrying, the SL/TP stay on'}, level='error')
            return await self._close_retry(job, attempts, error)

        if sale_held(row['id']):
            why = 'a guardian sale of this row is not counted yet: nothing more is sent'
            await self._close_waiting(job, 'CLOSE_UNJUDGEABLE', why)
            return await self._close_retry(job, attempts, why)
        proof = {'lot': lot}       # what the book proved while the fills could not be read
        pos, err = await self._close_read(info, wallet, coin, confirm_flat=hold)
        counted = await self._close_counted(info, wallet, coin, row, pos, proof)
        if counted is None:
            return await self._close_unjudged(job, attempts)
        step = self._close_plan(counted, pos, side, lot)
        self._close_step(job, 'read', error=err, **step.as_log())
        settled = await self._close_settle(job, row, step, exchange, coin, attempts,
                                           tp_cancelled=bool(job.get('resolved_close')))
        if settled:
            return settled

        # 19.7 step 5: the TP first, by recorded id (not-found = done); a failed cancel stops this attempt
        tp_oid = follower_guard.real_oid(row.get('tp_order_id'))
        if tp_oid:
            ok = await cancel_order_verified(exchange, coin, tp_oid, 'TP before a master CLOSE')
            self._close_step(job, 'cancel_tp', oid=tp_oid, ok=ok)
            if not ok:
                return await self._close_blocked(job, attempts, 'TP cancel failed')
        pos, err = await self._close_read(info, wallet, coin, confirm_flat=hold)   # a TP partial fill shrinks it
        counted = await self._close_counted(info, wallet, coin, row, pos, proof)
        if counted is None:
            return await self._close_unjudged(job, attempts)
        step = self._close_plan(counted, pos, side, lot)
        self._close_step(job, 'reread', error=err, **step.as_log())
        settled = await self._close_settle(job, row, step, exchange, coin, attempts, tp_cancelled=True)
        if settled:
            return settled

        # 19.7 step 6: the hint is on the row BEFORE the order (position_monitor labels TIME / LEADER only with a fill)
        hint = close_guard.exit_hint_for(job.get('payload_reason')) or 'TIME'
        try:
            async with self.db_pool.acquire() as conn:
                await conn.execute(SQL_CLOSE_HINT, row['id'], hint)
        except Exception as e:
            return await self._close_blocked(job, attempts, f'exit_hint write failed: {str(e)[:150]}')
        self._close_step(job, 'write_hint', exit_hint=hint)

        # 19.7 step 7: reduce-only close of min(venue, row remainder), never more (I1)
        meter = job['meter'] = _FillMeter(exchange, self.db_pool, row['id'], planned=row.get('close_fill_qty'))
        is_buy_to_close = step.exit_side == 'buy'
        if step.residual:
            await self._close_share(meter, info, wallet, coin, is_buy_to_close, step.qty)
        else:
            await hl_close_with_verification(meter, info, wallet, coin, is_buy_to_close, step.qty, self.round_price,
                                             source='trading')
        if meter.unresolved:                    # neither counted nor final: a retry settles it first
            self._close_step(job, 'close', qty=step.qty, exit_side=step.exit_side, reduce_only=True,
                             residual=step.residual, filled=meter.filled, fill_unknown=True)
            return await self._close_unresolved(job)
        after, err = await self._close_read(info, wallet, coin, confirm_flat=hold)
        filled = min(meter.filled, step.qty)
        if meter.unknown:                       # a 'filled' without totalSz: measure it from the position re-read
            if isinstance(after, bg.Pos) and after.side == (-1 if is_buy_to_close else 1):
                filled = max(filled, min(step.qty, max(0.0, (step.venue_qty or 0) - after.qty)))
            elif after is None:                 # verified flat: everything sent was filled
                filled = step.qty
            # a failed re-read: the fill is unknown, so nothing more is recorded (an over-count would mark the row
            # share closed and the next attempt would cancel the SL of a still-open position); the job retries
        self._close_step(job, 'close', qty=step.qty, exit_side=step.exit_side, reduce_only=True,
                         residual=step.residual, filled=filled, fill_unknown=meter.unknown)
        if filled - meter.recorded > 1e-9:      # measured from the position (the rungs record their own fills)
            try:
                async with self.db_pool.acquire() as conn:
                    await conn.execute(SQL_CLOSE_FILL, row['id'], Decimal(repr(float(filled - meter.recorded))))
                self._close_step(job, 'record_fill', close_fill_qty_added=filled)
            except Exception as e:
                self.logger.critical(f"   🚨 CLOSE fill record failed for row {row['id']}: {e}")
                close_event_log().emit('CLOSE_FILL_RECORD_FAILED', severity='critical',
                                       master_trade_id=job['master_trade_id'], position_id=row['id'],
                                       user_id=job['user_id'], filled=filled, error=repr(e)[:200])
        elif filled > 0:
            self._close_step(job, 'record_fill', close_fill_qty_added=filled)
        share = float(counted['quantity']) - float(counted.get('close_fill_qty') or 0)
        if after is not None and not meter.unknown and filled >= share - lot / 2:
            # our whole share is proven sold: what is on the coin is the customer's, and our SL could still sell it
            done = await self._close_finish(job, row, exchange, coin, attempts)
            if isinstance(after, bg.Pos):
                await self._close_alarm(job, close_guard.EV_RESIDUAL_NOT_OURS,
                                        f'the row share is closed; the venue rest ({after.qty}) is the user\'s own',
                                        venue_qty=after.qty, filled=filled)
            return done
        if after is None:
            self._close_step(job, 'verify_flat', flat=True)
            return await self._close_finish(job, row, exchange, coin, attempts)
        if not meter.sent:
            return await self._close_blocked(job, attempts, 'no close order could be sent')
        attempts += 1
        left = after.qty if isinstance(after, bg.Pos) else None
        self._close_step(job, 'verify_flat', flat=False, venue_qty=left, error=err)
        await self._close_alarm(job, close_guard.EV_RESIDUAL,
                                f'not flat after the close (venue {left if left is not None else "unknown"}); '
                                f'the SL is not cancelled', notify=attempts == 1, venue_qty=left, filled=filled,
                                attempts=attempts)
        if attempts >= close_guard.CLOSE_JOB_MAX_ATTEMPTS:
            await self._close_alarm(job, close_guard.EV_JOB_FAILED,
                                    f'not flat after {attempts} attempts; the SL was not cancelled: check the account',
                                    attempts=attempts)
            await self._close_job_set(job, 'failed', attempts, 'not flat after the close')
            return 'failed'
        return await self._close_retry(job, attempts, 'not flat after the close')

    @staticmethod
    def _close_plan(counted, pos, side, lot):
        """Our share through zero: whatever is on the coin now is the customer's. Settled as a closed share is:
        nothing sent, our resting legs cancelled by id, the job done; the monitor records the trade."""
        if counted.get('_share_over'):
            return close_guard.CloseStep(close_guard.DONE_ROW_SHARE_CLOSED, venue_qty=pos.qty,
                                         row_qty=float(counted['quantity']),
                                         detail='our share went through zero: the venue position is not ours')
        return close_guard.plan_close_step(counted, pos, side, lot=lot)

    async def _close_counted(self, info, wallet, coin, row, pos, proof: Dict) -> Optional[Dict]:
        """1.13: the row as close_guard must see it. close_fill_qty holds only CLOSE fills, so what our SL / TP
        already sold is added: the remainder of the row must never be taken from units the customer holds beside
        ours. None = it cannot be judged (nothing may be sent). With the fills unreadable only the book proves that
        nothing of ours filled: both recorded legs resting at full size (the live size proves nothing, the customer
        may have bought back what our leg sold). `proof` carries that between the two reads of one attempt: after
        the TP was cancelled, the SL still resting in full and an unchanged position stand for it."""
        if not isinstance(pos, bg.Pos) or row.get('status') != 'open':
            return row
        import position_monitor as pm      # it imports this module
        counted = float(row.get('close_fill_qty') or 0)
        pid, proven_at = row['id'], proof.get('qty')
        backoff = self._close_backoff.get(pid)
        if proven_at is None and backoff is not None and _mono() < backoff[1]:
            return None
        try:
            fills = await self._call(pm.fetch_fills, info, wallet, pm.fills_window_start(row), 'trading')
            anchor = pm.first_fill_ms(fills, [str(row.get('entry_order_id') or '')])
            view, fills, over = await self._call(pm.share_view, info, wallet, coin, row, fills, anchor, 'trading')
            if over:                      # through zero since our entry: what is there now is the customer's
                self._close_backoff.pop(pid, None)
                return dict(view, _share_over=True)
            if counted >= float(view['quantity']) - proof['lot'] / 2:
                self._close_backoff.pop(pid, None)
                return view                # what is counted covers what OUR entry really filled
            own = await self._call(pm.own_exit, info, wallet, coin, view, fills, self._exit_owners, 'trading')
            if own.unread:
                raise ValueError('an exit fill could not be identified')
        except Exception as e:
            self.logger.critical(f"   🚨 CLOSE: exit fills of row {row['id']} unreadable: {e}")
            if counted >= float(row.get('quantity') or 0) - proof['lot'] / 2:
                legs = None                # our entry may have filled more than the row: resting legs prove nothing
            elif proven_at is None:
                legs = ('sl_order_id', 'tp_order_id')
            elif pos.qty == proven_at:
                legs = ('sl_order_id',)
            else:
                legs = None
            if legs and _is_hold_row(row):
                legs = ('sl_order_id',)    # a hold has no TP: its stop alone is the proof
            if legs and await self._legs_rest_in_full(info, wallet, coin, row, legs, proof['lot']):
                proof['qty'] = pos.qty
                return row
            failures = (backoff[0] if backoff else 0) + 1
            delay = min(CLOSE_BACKOFF_FIRST_S * 2 ** min(failures - 1, 10), CLOSE_BACKOFF_MAX_S)
            self._close_backoff[pid] = (failures, _mono() + delay)
            return None
        self._close_backoff.pop(pid, None)
        closed = max(counted + own.legs, own.evidence.quantity if own.evidence else 0.0)
        return dict(view, close_fill_qty=closed) if closed > 0 else view

    async def _legs_rest_in_full(self, info, wallet, coin, row, keys, lot) -> bool:
        """True only when every recorded leg of `keys` rests on the book at the row's full size. A TP that does not
        rest (we cancel it ourselves) also proves it when its own orderStatus is cancelled with nothing filled."""
        oids = [follower_guard.real_oid(row.get(k)) for k in keys]
        if not all(oids):
            return False
        try:
            hl_rate.charge(hl_rate.W_FRONTEND_OPEN_ORDERS, 'trading')
            book = await self._call(info.frontend_open_orders, wallet)
            need = float(row['quantity']) - lot / 2
            full = {str(o.get('oid')) for o in book if o.get('coin') == coin and float(o.get('sz') or 0) >= need}
        except Exception as e:
            self.logger.critical(f"   🚨 CLOSE: open orders of row {row['id']} unreadable: {e}")
            return False
        for key, oid in zip(keys, oids):
            if oid not in full and not (key == 'tp_order_id'
                                        and await self._cancelled_unfilled(info, wallet, coin, oid, need)):
                return False
        return True

    async def _cancelled_unfilled(self, info, wallet, coin, oid, need: float) -> bool:
        try:
            hl_rate.charge(hl_orders.W_ORDER_STATUS, 'trading')
            reply = await self._call(info.query_order_by_oid, wallet, int(oid))
            order, status = reply['order']['order'], reply['order']['status']
            return (str(order['oid']) == oid and order['coin'] == coin and str(status).lower().endswith('canceled')
                    and float(order['origSz']) >= need
                    and float(order['origSz']) - float(order['sz']) == 0)
        except Exception as e:
            self.logger.critical(f"   🚨 CLOSE: orderStatus of TP {oid} unreadable: {e}")
            return False

    async def _close_waiting(self, job: Dict, code: str, message: str):
        """A CLOSE job that waits: said once per job and cause (event, error_logs, mail), never silent."""
        key = (job['position_id'], code)
        if key in self._close_alarmed:
            return
        self._close_alarmed.add(key)
        await self._close_alarm(job, code, message, severity='critical')
        await notify_admin(title=f"{code} (HL)",
                           details={'User': job.get('email'), 'Position': job['position_id'],
                                    'Detail': message + '; retried. This job does not cancel the SL (not '
                                                        'checked that one rests)'}, level='error')

    async def _close_blocked(self, job: Dict, attempts: int, why: str) -> str:
        """No close order went out: retried without using up an attempt."""
        await self._close_waiting(job, 'CLOSE_WAITING', why)
        return await self._close_retry(job, attempts, why)

    async def _close_unjudged(self, job: Dict, attempts: int) -> str:
        why = 'our exit fills cannot be read and the book does not prove nothing of ours filled: nothing sent'
        await self._close_waiting(job, 'CLOSE_UNJUDGEABLE', why)
        return await self._close_retry(job, attempts, why)

    async def _close_settle(self, job, row, step, exchange, coin, attempts, tp_cancelled) -> Optional[str]:
        """Every plan_close_step code except CLOSE ends this attempt here; None means 'go on and close'."""
        code = step.code
        if code == close_guard.CLOSE:
            return None
        if code == close_guard.RETRY_READ_UNKNOWN:
            return await self._close_blocked(job, attempts, f'venue read unknown: {step.detail}')
        if code == close_guard.DONE_ALREADY_FLAT:
            if tp_cancelled:                    # 19.7 step 5: flat after the TP cancel -> step 8 (the SL)
                return await self._close_finish(job, row, exchange, coin, attempts)
            await self._close_job_set(job, 'done', attempts, None)
            return 'done'
        if code == close_guard.FAIL_SIDE_MISMATCH:
            await self._close_alarm(job, close_guard.EV_SIDE_MISMATCH, f'no order sent: {step.detail}')
            # the prefix keeps a re-arm off this job
            await self._close_job_set(job, 'failed', attempts, f'{close_guard.FAIL_SIDE_MISMATCH}: {step.detail}')
            return 'failed'
        if code == close_guard.DONE_ROW_SHARE_CLOSED:
            await self._close_alarm(job, close_guard.EV_RESIDUAL_NOT_OURS,
                                    f'the row share is closed; the venue rest ({step.venue_qty}) is the user\'s own',
                                    venue_qty=step.venue_qty, close_fill_qty=step.close_fill_qty)
            for key, label in (('tp_order_id', 'TP'), ('sl_order_id', 'SL')):
                oid = follower_guard.real_oid(row.get(key))
                if oid and not await cancel_order_verified(exchange, coin, oid, f'{label} after a master CLOSE'):
                    await self._close_alarm(job, close_guard.EV_LEG_LEFT, f'{label} {oid} could not be cancelled',
                                            oid=oid)
            await self._close_job_set(job, 'done', attempts, None)
            return 'done'
        if code == close_guard.DONE_DUST:
            await self._close_alarm(job, close_guard.EV_DUST, 'under one lot left on the venue: nothing to close',
                                    venue_qty=step.venue_qty)
            await self._close_job_set(job, 'done', attempts, None)
            return 'done'
        if code == close_guard.DEFER_RECOVERY:
            await self._close_job_set(job, 'deferred', attempts, 'needs_recovery: the recovery lane owns it')
            return 'deferred'
        if code == close_guard.DONE_ROW_INACTIVE:
            await self._close_job_set(job, 'done', attempts, None)
            return 'done'
        await self._close_alarm(job, close_guard.EV_JOB_FAILED, f'no order sent ({code}): {step.detail}')
        await self._close_job_set(job, 'failed', attempts, f'{code}: {step.detail}')
        return 'failed'

    async def _close_finish(self, job, row, exchange, coin, attempts) -> str:
        """19.7 step 8: flat, or our whole share sold -> cancel the SL by recorded id; a failure is CLOSE_LEG_LEFT (the guardian's
        _cancel_row_legs removes it). The job is done either way."""
        sl_oid = follower_guard.real_oid(row.get('sl_order_id'))
        if sl_oid:
            ok = await cancel_order_verified(exchange, coin, sl_oid, 'SL after a master CLOSE')
            self._close_step(job, 'cancel_sl', oid=sl_oid, ok=ok)
            if not ok:
                await self._close_alarm(job, close_guard.EV_LEG_LEFT,
                                        f'SL {sl_oid} could not be cancelled after the close', oid=sl_oid)
        await self._close_job_set(job, 'done', attempts, None)
        return 'done'

    async def _close_share(self, meter, info, wallet, coin, is_buy_to_close, qty):
        """The residual case (the venue holds more than the row's share): the C41 reduce-only IOC ladder, but every
        rung sends only what is LEFT of the share (qty - filled so far), so a partial fill can never grow the
        close past the row (I1). A rung whose outcome cannot be proven stops the ladder."""
        for i, slip in enumerate(CLOSE_LADDER):
            left = self.round_size(coin, qty - meter.filled)
            if left <= 0 or meter.unknown or meter.unresolved:
                return
            if i:
                await asyncio.sleep(i)
            try:
                hl_rate.charge(hl_rate.W_ALL_MIDS, 'trading')
                mids = await self._call(info.all_mids)
                mid = float((mids or {}).get(coin) or 0)
                if mid <= 0:
                    self.logger.critical(f"   ❌ CLOSE share attempt {i + 1}: no mid price for {coin}")
                    continue
                px = self.round_price(mid * (1 + slip) if is_buy_to_close else mid * (1 - slip))
                got, _, _ = await _send_rung(meter, info, wallet, coin, is_buy_to_close, left, px,
                                             executor=self._pool)
                if got is None:          # refused before the send, or unproven: nothing more is sent
                    return
            except Exception as e:
                self.logger.critical(f"   ❌ CLOSE share attempt {i + 1} ({slip:.0%}) raised: {e}")

    async def _close_read(self, info, wallet, coin, confirm_flat=False):
        """(bracket_guard.Pos | None for flat | bracket_guard.UNKNOWN, error text) from one user_state read.
        confirm_flat (a hold): 'flat' needs a second good read VERIFY_FLAT_GAP_S later; its answer then stands."""
        try:
            hl_rate.charge(hl_rate.W_USER_STATE, 'trading')
            state = await self._call(info.user_state, wallet)
            szi = coin_szi(state, coin)
        except Exception as e:
            return bg.UNKNOWN, f'{type(e).__name__}: {str(e)[:150]}'
        if szi == 0:
            if not confirm_flat:
                return None, None
            await asyncio.sleep(self.VERIFY_FLAT_GAP_S)
            return await self._close_read(info, wallet, coin)
        return bg.Pos(1 if szi > 0 else -1, abs(szi)), None

    def _close_lot(self, coin: str) -> Optional[float]:
        """The coin's lot (10 ** -szDecimals), reloading the metadata once when the coin is missing; None if unknown."""
        if coin not in self.asset_meta:
            self._load_asset_meta()
        meta = self.asset_meta.get(coin)
        if not meta or meta.get('szDecimals') is None:
            return None
        try:
            return 10 ** -int(meta['szDecimals'])
        except (TypeError, ValueError):
            return None

    def _close_step(self, job: Dict, stage: str, **fields):
        """CLOSE_JOB_STEP: `step` is the execute_close stage; a planner record (CloseStep.as_log) goes in as `plan`."""
        if 'step' in fields:
            fields['plan'] = fields.pop('step')
        close_event_log().emit(close_guard.EV_JOB_STEP, master_trade_id=job['master_trade_id'],
                               position_id=job['position_id'], user_id=job['user_id'], step=stage, **fields)

    async def _close_retry(self, job: Dict, attempts: int, error: str) -> str:
        await self._close_job_set(job, 'pending', attempts, error)
        return 'pending'

    async def _close_job_set(self, job: Dict, status: str, attempts: int, error) -> bool:
        """Status-guarded job write (a done/failed job never reopens) + a CLOSE_JOB_OUTCOME event."""
        err = str(error)[:500] if error else None
        try:
            async with self.db_pool.acquire() as conn:
                await conn.execute(SQL_CLOSE_JOB_SET, job['position_id'], status, int(attempts), err)
        except Exception as e:
            self.logger.error(f"❌ close_jobs UPDATE failed for row {job['position_id']}: {e}")
            close_event_log().emit('CLOSE_JOB_WRITE_FAILED', severity='error', master_trade_id=job['master_trade_id'],
                                   position_id=job['position_id'], user_id=job['user_id'], status=status,
                                   error=repr(e)[:200])
            return False
        close_event_log().emit(close_guard.EV_JOB_OUTCOME, master_trade_id=job['master_trade_id'],
                               position_id=job['position_id'], user_id=job['user_id'], status=status,
                               previous=job.get('job_status'), attempts=int(attempts), last_error=err)
        job['job_status'], job['attempts'] = status, int(attempts)
        return True

    async def _close_alarm(self, job: Dict, event: str, message: str, severity: Optional[str] = None,
                           notify: bool = True, **fields):
        """A close-path alarm: the close event, an error_logs row (named like the event) and, for the critical
        ones (side mismatch, job failed/expired, residual), an admin e-mail."""
        close_event_log().emit(event, severity=severity, master_trade_id=job['master_trade_id'],
                               position_id=job['position_id'], user_id=job['user_id'], message=message, **fields)
        await log_error_to_db(self.db_pool, job.get('api_key') or 'system', event, message,
                              {'position_id': job['position_id'], 'master_trade_id': job['master_trade_id']})
        if notify and event in CLOSE_CRITICAL_NOTIFY:
            await notify_admin(title=f"{event} (HL)",
                               details={'User': job.get('email'), 'Position': job['position_id'],
                                        'Master Trade': job['master_trade_id'], 'Detail': message},
                               level='error')

    async def poll_and_execute(self):
        """
        Single poll cycle - check all users for signals.
        Batched execution.
        """
        # T1 CLOSE: master close jobs run first, and their failure never blocks the signal poll
        try:
            await self.process_close_jobs()
        except Exception as e:
            self.logger.error(f"❌ process_close_jobs failed: {type(e).__name__}: {str(e)[:200]}")
            now = datetime.utcnow()
            last = getattr(self, '_close_error_logged_at', None)
            if last is None or (now - last).total_seconds() >= CLOSE_ERROR_LOG_EVERY_S:
                self._close_error_logged_at = now
                await log_error_to_db(self.db_pool, "system", "CLOSE_JOBS_ERROR", str(e)[:200])
        if self.sdk_missing:
            await self._report_sdk_missing()
            return                     # deliveries stay unclaimed
        pending = await self.get_pending_signals_batched()
        if pending:
            self._ada_idle.clear()
            try:
                await self._run_entries(pending, T1_PLAN)
            finally:
                self._ada_idle.set()
        # Holds, also when no ADA signal is pending: this only starts tasks, so CLOSE jobs and ADA polls never wait
        # for a hold customer
        self._report_stuck_holds()
        if config.hold_switch()['requested'] and not self._stopping:
            try:
                await self._poll_holds()
            except Exception as e:
                self.logger.error(f"❌ hold poll failed: {type(e).__name__}: {str(e)[:200]}")
                if self._hourly('HOLD_POLL_ERROR'):
                    self._hold_alarm('HOLD_POLL_ERROR', f"{type(e).__name__}: {str(e)[:200]}", mail=False)

    def _hold_alarm(self, code, why, api_key="system", context=None, details=None, mail=True):
        """Mail and error row in the background: an alarm never holds up the cycle."""
        async def send():
            if mail:
                await notify_admin(title=f"{code} (HL)", details=dict(details or {}, Handling=why), level="error")
            await self._log_error_bounded(api_key, code, why, context)
        ou._spawn_background(send())

    def _report_stuck_holds(self):
        """A place taken for over HOLD_STUCK_S: critical, hourly per customer. The task is never cancelled: an order
        may be out."""
        now = _mono()
        old = [uid for uid, (_, started) in self._hold_running.items() if now - started > HOLD_STUCK_S]
        full = len(old) >= HOLD_CONCURRENCY
        for uid in old:
            if not self._hourly(('HOLD_ENTRY_STUCK', uid, full)):
                continue
            why = (f"The BNB hold entry of user {uid} has not finished after {int(HOLD_STUCK_S / 60)} minutes: check "
                   "the account and its hold row. It is not cancelled (an order may be out)")
            if full:
                why += ". ALL hold places are stuck: no hold can be entered until a restart"
            self.logger.critical(f"🚨 HOLD_ENTRY_STUCK: {why}")
            self._hold_alarm('HOLD_ENTRY_STUCK', why, context={"user_id": uid}, details={"User": uid})

    def _hourly(self, code) -> bool:
        now = _mono()
        if code in self._hold_alarmed and now - self._hold_alarmed[code] < HOLD_ALARM_EVERY_S:
            return False
        self._hold_alarmed[code] = now
        return True

    async def _report_hold_market_missing(self):
        if not self._hourly('HOLD_MARKET_MISSING'):
            return
        why = f"{HOLD_COIN} is not in the Hyperliquid metadata: NO BNB hold is entered"
        self.logger.critical(f"🚨 HOLD_MARKET_MISSING: {why}")
        self._hold_alarm('HOLD_MARKET_MISSING', why)

    async def _poll_holds(self):
        """Switch and market checks, one pending read, then one retained task per waiting customer while a place is
        free. Never awaits an entry."""
        switch = config.hold_switch()
        if not switch['effective']:
            if switch['requested'] and self._hourly('HOLD_NOT_EFFECTIVE'):
                why = "HOLD_ENABLED is on but GUARDIAN_MODE is not enforce: NO BNB hold is entered"
                self.logger.critical(f"🚨 HOLD_NOT_EFFECTIVE: {why}")
                self._hold_alarm('HOLD_NOT_EFFECTIVE', why)
            return
        if HOLD_COIN not in self.asset_meta:
            await _bounded(self._entry_meta(HOLD_COIN), HOLD_POLL_TIMEOUT_S)     # a timeout fails this hold poll
            if HOLD_COIN not in self.asset_meta:
                await self._report_hold_market_missing()
                return
        if len(self._hold_running) >= HOLD_CONCURRENCY:
            return
        pending = self._in_entry_order(await _bounded(self._read_pending_holds(), HOLD_POLL_TIMEOUT_S))
        pending = self._drop_refused_holds(pending)     # they take none of the places
        # whoever was started longest ago first: customers who are always refused must not keep the places
        pending.sort(key=lambda p: self._hold_started.get(p['user_id'], -math.inf))
        for item in pending:
            uid = item['user_id']
            if self._stopping or len(self._hold_running) >= HOLD_CONCURRENCY:
                return
            if uid in self._hold_running:
                continue
            task = asyncio.ensure_future(self._execute_signal_for_user(item, HOLD_PLAN))
            self._hold_started[uid] = _mono()
            self._hold_running[uid] = (task, self._hold_started[uid])
            task.add_done_callback(functools.partial(self._hold_done, uid))

    def _drop_refused_holds(self, pending) -> List[Dict]:
        """The offers no rule refuses. Refusals not yet reported go out in ONE background task, one after another:
        the cycle does not wait, and many of them never take the database pool from CLOSE jobs or ADA."""
        allowed, reports = [], []
        for item in pending:
            try:
                user, signal = self._user_and_signal(item)
                refusal = self._entry_refusal(user, signal, HOLD_PLAN)
            except Exception:
                refusal = None          # the customer's own task fails on it and reports it
            if refusal is None:
                allowed.append(item)
            elif self._refusal_due(*refusal):
                reports.append((user, signal, refusal[1], refusal[2]))

        async def send():
            for report in reports:
                try:
                    await self._send_refusal(*report)
                except Exception as e:
                    self.logger.error(f"❌ {report[2]} not reported: {repr(e)[:150]}")
        if reports:
            ou._spawn_background(send())
        return allowed

    def _hold_done(self, uid, task):
        if self._hold_running.get(uid, (None,))[0] is task:
            del self._hold_running[uid]
        if not task.cancelled() and task.exception() is not None:
            self.logger.error(f"❌ hold entry of user {uid} raised: {task.exception()!r}"[:300])

    async def _read_pending_holds(self) -> List[Dict]:
        async with self.db_pool.acquire() as conn:
            return [dict(r) for r in await conn.fetch(SQL_PENDING_HOLDS)]

    @staticmethod
    def _in_entry_order(pending):
        random.shuffle(pending)
        # newest signal first (stable: random among users of one signal), so a waiting older one cannot beat it
        pending.sort(key=lambda p: p['signal_created_at'], reverse=True)
        return pending

    async def _run_entries(self, pending, plan: EntryPlan):
        pending = self._in_entry_order(pending)
        
        self.logger.info(f"📡 Found {len(pending)} pending {plan.kind} signal(s) to execute")
        
        BATCH_SIZE = 25
        BATCH_DELAY = 0.05  # 50ms
        
        for i in range(0, len(pending), BATCH_SIZE):
            batch = pending[i:i + BATCH_SIZE]
            
            await asyncio.gather(*[
                self._execute_signal_for_user(item, plan) for item in batch
            ], return_exceptions=True)
            
            if i + BATCH_SIZE < len(pending):
                await asyncio.sleep(BATCH_DELAY)
    
    @staticmethod
    def _user_and_signal(item: Dict) -> tuple:
        """A pending row as the (user, signal) the entry pipeline takes."""
        user = {
            'id': item['user_id'],
            'api_key': item['api_key'],
            'email': item['email'],
            'hl_private_key_encrypted': item['hl_private_key_encrypted'],
            'hl_wallet_address': item['hl_wallet_address'],
            'api_wallet_expires_at': item.get('api_wallet_expires_at'),
        }
        
        signal = {
            'delivery_id': item['delivery_id'],
            'signal_id': item['signal_id'],
            'action': item['action'],
            'symbol': item['symbol'],
            'entry_price': item['entry_price'],
            'stop_loss': item['stop_loss'],
            'take_profit': item['take_profit'],
            'leverage': item['leverage'],
            'risk_pct': item['risk_pct'],
            'created_at': item['signal_created_at'],
            'strategy': item.get('strategy') or 't1',
            'offer_ms': item.get('offer_ms'),
            'hold_r_b': item.get('hold_r_b'),
            'hold_n2': item.get('hold_n2'),
            'master_trade_id': item.get('master_trade_id'),
        }
        return user, signal

    async def _execute_signal_for_user(self, item: Dict, plan: EntryPlan = T1_PLAN):
        """Execute a single signal for a single user."""
        user_short = item['api_key'][:15] + "..."
        
        try:
            user, signal = self._user_and_signal(item)
            
            # a user waiting for the recovery lane is never marked in flight (no token, no lock, no claim);
            # the claim's own condition still guards the race
            if await self._refused_before_claim(user, signal, plan):
                return
            if item['waiting_row_id'] is not None:
                await self._report_blocked_entry(
                    user, signal, convert_symbol_to_hl(signal['symbol']),
                    {'id': item['waiting_row_id'], 'status': 'needs_recovery', 'released': True})
                return
            
            self.logger.info(f"✨ {user_short}: Signal found - {signal['action']} {signal['symbol']}")
            
            success = await self.execute_trade(user, signal, plan)
            
            if success:
                self.logger.info(f"✅ {user_short}: Trade executed successfully")
            else:
                self.logger.warning(f"⚠️ {user_short}: Trade not executed")
                
        except Exception as e:
            self.logger.error(f"❌ {user_short}: Error - {e}")
            await log_error_to_db(self.db_pool, item.get('api_key', 'unknown'),
                "SIGNAL_PROCESSING_ERROR", str(e)[:200], {"signal_id": item.get('signal_id')})
    
    async def _report_ignored_modes(self):
        """Once at start: a mistake in the accepted-modes variable must not only show as missed trades."""
        ignored, nobody = hl_account.env_problems()
        if not ignored:
            return
        why = f"{hl_account.MODES_ENV} names values the code does not know{_ignored_modes_text()}. " + (
            "Nobody is accepted: no new entry for anyone until it is fixed" if nobody else
            f"Accepted: {', '.join(sorted(hl_account.accepted_modes()))}")
        self.logger.error(f"🚨 HL_MODE_ENV_IGNORED: {why}")
        await notify_admin(title="HL_MODE_ENV_IGNORED (HL)", details={"Handling": why}, level="error")
        await self._log_error_bounded('system', "HL_MODE_ENV_IGNORED", why, {"ignored": ignored})

    async def run(self):
        """Main loop - polls continuously every 10 seconds."""
        self.logger.info("=" * 60)
        self.logger.info("🚀 HOSTED TRADING LOOP (HYPERLIQUID) STARTED")
        self.logger.info(f"   Network: {'TESTNET' if USE_TESTNET else 'MAINNET'}")
        self.logger.info("=" * 60)
        self.logger.info(f"🔄 Poll interval: {POLL_INTERVAL_SECONDS} seconds")
        self.logger.info(f"💰 Risk per trade: From signal (2-3%), default {DEFAULT_RISK_PERCENTAGE*100:.0f}%")
        self.logger.info(f"📊 Slippage tolerance: {SLIPPAGE_BPS} bps")
        self.logger.info("=" * 60)
        
        poll_count = 0
        last_status_log = datetime.now()
        outages, down_since, mailed = 0, None, False
        await self._report_ignored_modes()

        try:
            while True:
                try:
                    poll_count += 1
                    await self.poll_and_execute()
                    outages, down_since, mailed = 0, None, False

                    if (datetime.now() - last_status_log).total_seconds() >= 300:
                        self.logger.info(f"💓 Trading loop alive - Poll #{poll_count}")
                        last_status_log = datetime.now()
                
                    await asyncio.sleep(POLL_INTERVAL_SECONDS)
                    
                except asyncio.CancelledError:
                    self.logger.info("🛑 Trading loop cancelled")
                    break
                
                except Exception as e:
                    if is_db_outage(e):
                        outages += 1
                        down_since = _mono() if down_since is None else down_since
                        delay = min(POLL_INTERVAL_SECONDS * 2 ** min(outages - 1, 10), DB_BACKOFF_MAX_S)
                        self.logger.warning(f"⚠️ Database unreachable ({outages}), retrying in {delay}s: {e}")
                        if not mailed and _mono() - down_since >= DB_OUTAGE_MAIL_S:
                            mailed = True
                            await notify_database_error("trading loop (unreachable for 5 minutes)", e)
                        await asyncio.sleep(delay)
                        continue
                    self.logger.error(f"❌ Error in trading loop: {e}")
                    import traceback
                    traceback.print_exc()
                    await log_error_to_db(self.db_pool, "system", "TRADING_LOOP_ERROR",
                        str(e)[:200], {"poll_count": poll_count})
                    await notify_critical_error("TRADING_LOOP_ERROR", str(e), "hosted_trading_loop.run")
                    await asyncio.sleep(10)
        finally:
            self._stopping = True      # started hold entries finish; no new one starts


async def start_hosted_trading(db_pool):
    """Start the hosted trading loop. Call from main.py startup."""
    await asyncio.sleep(35)  # Wait for DB tables to be ready

    loop = await _build_loop(db_pool)
    await loop.run()


async def _build_loop(db_pool) -> 'HostedTradingLoop':
    """HostedTradingLoop(db_pool), retried until Hyperliquid answers: the task never ends for an outage. Built in a
    thread, so a slow request stalls no other service."""
    delay, alarmed_at = START_RETRY_FIRST_S, None
    while True:
        try:
            return await asyncio.to_thread(HostedTradingLoop, db_pool)
        except Exception as e:
            logger.error(f"❌ Trading loop start failed, retrying in {delay}s: {type(e).__name__}: {str(e)[:150]}")
            if alarmed_at is None or _mono() - alarmed_at >= START_ALARM_EVERY_S:
                alarmed_at = _mono()
                await notify_admin(
                    title="HL_START_FAILED (HL)",
                    details={"Error": repr(e)[:300],
                             "Handling": "No entries or closes until the trading loop starts; it keeps retrying"},
                    level="error")
        await asyncio.sleep(delay)
        delay = min(delay * 2, START_RETRY_MAX_S)
