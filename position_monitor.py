"""
Nike Rocket Position Monitor v1.0 - Hyperliquid
============================================================================

Monitors positions and records P&L when they close.
Hyperliquid Position Monitor v3.0.

- Uses info.user_state(wallet) for positions instead of fetch_positions()
- Uses info.user_fills(wallet) for fill history instead of fetch_my_trades()
- Uses info.open_orders(wallet) for order status
- No CCXT - direct Hyperliquid SDK
- Fingerprint: wallet address (no trade history hashing needed)
- Symbol matching: coin name (e.g., "ADA") instead of ADA

30-DAY BILLING FLOW:
1. Trade closes → Record profit in trades table (fee_charged = 0)
2. Update current_cycle_profit in follower_users (accumulated)
3. At end of 30 days, billing service calculates fee on total profit
4. Coinbase invoice sent if profitable

Author: Nike Rocket Team
"""

import asyncio
import functools
import logging
import math
import os
import random
import time
import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Optional, Dict, Any, List

from hyperliquid.info import Info
from hyperliquid.exchange import Exchange
from hyperliquid.utils import constants
from eth_account import Account
from cryptography.fernet import Fernet
import follower_guard
import hl_orders
import hl_rate
from hosted_trading_loop import coin_szi
from order_utils import cancel_order_verified, notify_admin

from config import (
    utc_now, to_naive_utc,
    ERROR_MESSAGE_MAX_LENGTH, ERROR_CONTEXT_MAX_LENGTH,
    get_fee_rate, get_tier_display
)

# Configuration
CHECK_INTERVAL_SECONDS = 60
FILL_LOOKBACK_HOURS = 24             # audit scan of a user with no stored fill yet
HL_TIMEOUT_S = 10.0                  # requests timeout of every Info / Exchange
HL_THREADS = 2
FLAT_CONFIRM_GAP_S = 2.0             # a position is flat only after two good reads this far apart
NO_EXIT_FILL_S = 600.0               # flat on every read this long without (all of) its exit fills
UNKNOWN_OID_S = 600.0                # orderStatus knows no order for a fill's oid this long: not ours (alarm)
FILLS_BACKOFF_S = 60.0               # after an unreadable fills read a row waits this long, doubling ...
FILLS_BACKOFF_MAX_S = 600.0          # ... to this
READ_FAIL_TICKS = 3                  # position reads failing this many ticks in a row mail (one mail for all rows)
LEG_WAIT_S = 600.0                   # a FLAT row waits this long for its resting orders to be proven gone
SCAN_EVERY_S = 300.0
SCAN_OVERLAP_MS = 60_000
SCAN_BUDGET_WAIT_S = 60.0
FILLS_PAGE = 2000                    # HL's cap per user_fills_by_time answer
FILLS_MAX_PAGES = 5
FILLS_WINDOW_MS = 86_400_000         # how far before the row's opened_at its fills are read (never a filter)
CLOCK_SKEW_MS = 30_000               # DB clock vs HL clock, for the pre-row time
ALARM_EVERY_S = 3600.0
SHARE_RECHECK_S = 600.0              # a row whose coin size did not move is re-proven this often
OWNER_LOOKUPS = 8                    # orderStatus-by-oid per row and round: one account cannot use up the meter
OWNER_CACHE_MAX = 20000
OWNER_LOOKBACK_MS = 86_400_000       # without our entry fill: exits from this long before opened_at are looked at
STARTUP_DELAY_MAX_S = 300
DB_OUTAGE_MAIL_S = 300.0

# Statements of this module (tagged: tests route on the tags)
SQL_EXIT_LABEL = (
    "/* t1c:exit_hint */ SELECT op.exit_hint, op.close_fill_qty, op.close_job_fill_qty, (SELECT 1 FROM close_jobs cj "
    "WHERE cj.position_id = op.id AND (cj.status = 'pending' OR (cj.status = 'done' AND "
    "cj.updated_at > NOW() - INTERVAL '180 seconds')) LIMIT 1) AS job_busy FROM open_positions op WHERE op.id = $1")
# the pre-row is written in the same transaction that stamps this, before the entry order is sent. The newest stamp:
# a re-offered signal keeps the older deliveries, and an old one would move the anchor before the customer's own sales
SQL_PRE_ROW_TIME = (
    "/* mon:pre_row_time */ SELECT MAX(acknowledged_at) FROM signal_deliveries "
    "WHERE signal_id = $1 AND user_id = $2")
SQL_CLOSE_ROW = (
    "/* mon:close */ UPDATE open_positions SET status = 'closed', last_fill_at = NOW() "
    "WHERE id = $1 AND status = 'open' RETURNING id")
SQL_END_ROW = (
    "/* mon:end */ UPDATE open_positions SET status = $2, last_fill_at = NOW() "
    "WHERE id = $1 AND status = 'open' RETURNING id")
SQL_INSERT_TRADE = (
    "/* mon:trade */ INSERT INTO trades (user_id, signal_id, trade_id, hl_order_id, opened_at, closed_at, symbol, "
    "side, entry_price, exit_price, position_size, leverage, profit_usd, profit_percent, exit_type, fee_charged, "
    "notes) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17) "
    "ON CONFLICT DO NOTHING RETURNING id")
SQL_USER_TOTALS = (
    "/* mon:totals */ UPDATE follower_users SET total_trades = COALESCE(total_trades, 0) + 1, "
    "total_profit = COALESCE(total_profit, 0) + $1, "
    "current_cycle_profit = COALESCE(current_cycle_profit, 0) + $1, "
    "current_cycle_trades = COALESCE(current_cycle_trades, 0) + 1 WHERE id = $2")
SQL_BILLING_START = (
    "UPDATE follower_users SET billing_cycle_start = $2 WHERE id = $1 AND billing_cycle_start IS NULL")
# a hold the customer must not be put back into (STOPPED_OUT / NEEDS_REVIEW), keyed by the leader's trade
SQL_SITOUT = (
    "/* mon:sitout */ INSERT INTO hold_sitouts (user_id, master_trade_id, reason) "
    "SELECT $1::integer, s.master_trade_id, $3::varchar FROM signals s "
    "WHERE s.id = $2::integer AND s.master_trade_id IS NOT NULL ON CONFLICT (user_id, master_trade_id) DO NOTHING")
# fill audit trail: only users with an active row, or one ended in the last hour
SQL_SCAN_USERS = (
    "/* mon:scan_users */ SELECT u.id, u.api_key, u.hl_private_key_encrypted, u.hl_wallet_address, "
    "(SELECT MAX(pf.fill_timestamp) FROM position_fills pf WHERE pf.user_id = u.id) AS last_fill "
    "FROM follower_users u WHERE u.hl_private_key_encrypted IS NOT NULL AND EXISTS "
    "(SELECT 1 FROM open_positions op WHERE op.user_id = u.id AND (op.status IN ('open', 'needs_recovery') "
    "OR op.last_fill_at > NOW() - INTERVAL '1 hour'))")

_clock = time.monotonic              # own_exit's unknownOid ages (tests patch it)

USE_TESTNET = os.getenv("USE_TESTNET", "false").lower() == "true"

# Setup logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("POSITION_MONITOR")

# Encryption for credentials
ENCRYPTION_KEY = os.getenv("CREDENTIALS_ENCRYPTION_KEY")
cipher = Fernet(ENCRYPTION_KEY.encode()) if ENCRYPTION_KEY else None


async def log_error_to_db(pool, api_key: str, error_type: str, error_message: str, context: Optional[Dict] = None):
    """Log error to error_logs table"""
    try:
        async with pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO error_logs (api_key, error_type, error_message, context) 
                   VALUES ($1, $2, $3, $4)""",
                api_key[:20] + "..." if api_key and len(api_key) > 20 else api_key,
                error_type,
                error_message[:ERROR_MESSAGE_MAX_LENGTH] if error_message else None,
                json.dumps(context)[:ERROR_CONTEXT_MAX_LENGTH] if context else None
            )
    except Exception as e:
        logger.error(f"Failed to log error to DB: {e}")


def is_hold(row: dict) -> bool:
    """A BNB hold row (wave 3). A row without the column or with NULL is a T1 row."""
    return str(row.get('kind') or 't1').lower() == 'hold'


def _sl_match_pct() -> Optional[float]:
    """HOLD_SL_MATCH_PCT: how far above its stop a hold's exit still counts as the stop (blank = 0.02). None when
    unreadable or out of range (no SL label: the row is reviewed)."""
    raw = (os.getenv('HOLD_SL_MATCH_PCT') or '').strip()
    if not raw:
        return 0.02
    try:
        tol = float(raw)
    except ValueError:
        return None
    return tol if 0 < tol < 0.5 else None


def hold_exit_type(position: dict, hint: Optional[str], exit_price) -> Optional[str]:
    """A hold's exit label: 'LEADER' (the leader's close filled), 'SL' (at or below its stop, within the tolerance),
    else None = review, record nothing. A hold has no take profit: target_tp is never read."""
    try:
        price = float(exit_price)
        if not (math.isfinite(price) and price > 0):
            return None
        if hint == 'LEADER':
            return 'LEADER'
        stop = float(position['target_sl'])
    except (KeyError, TypeError, ValueError):
        return None
    tol = _sl_match_pct()
    if tol is None or not (math.isfinite(stop) and stop > 0):
        return None
    return 'SL' if price <= stop * (1 + tol) else None


class CredentialError(Exception):
    """The stored HL key is missing or cannot be decrypted."""


class FillsBackoff:
    """Per key (row): after an unreadable or too-long fills read the next one waits, 60 s doubling to 10 min, so one
    account's history cannot use up the shared weight or the threads."""

    def __init__(self):
        self._held: Dict[Any, tuple] = {}      # key -> (delay, not before)

    def waiting(self, key, now: float) -> bool:
        return key in self._held and now < self._held[key][1]

    def failed(self, key, now: float):
        delay = min(self._held[key][0] * 2, FILLS_BACKOFF_MAX_S) if key in self._held else FILLS_BACKOFF_S
        self._held[key] = (delay, now + delay)

    def ok(self, key):
        self._held.pop(key, None)


# ==================== Exit evidence (reusable; parity spec 1.8, 1.13) ====================

@dataclass(frozen=True)
class ExitEvidence:
    """The closing fills that belong to one row's exit."""
    quantity: float        # covered size, never more than the row's quantity
    avg_price: float       # size-weighted price of the covered size
    closed_pnl: float      # HL's closedPnl of the covered size (last fill pro rata)
    complete: bool         # covers the whole row quantity


def fetch_fills(info, wallet: str, start_ms: int, source: str = 'monitor') -> List[dict]:
    """Every fill of `wallet` since start_ms. Blocking. Raises on any reply that is not a complete list."""
    rows, seen = [], set()
    for _ in range(FILLS_MAX_PAGES):
        hl_rate.charge(hl_rate.W_USER_FILLS, source)
        page = info.user_fills_by_time(wallet, start_ms)
        if not isinstance(page, list) or not all(isinstance(f, dict) for f in page):
            raise ValueError('unrecognised fills reply: %s' % str(page)[:200])
        hl_rate.charge(hl_rate.extra_fill_weight(page), source)
        for f in page:
            key = f.get('tid') or (f.get('time'), f.get('oid'), f.get('sz'), f.get('px'), f.get('hash'))
            if key not in seen:
                seen.add(key)
                rows.append(f)
        if len(page) < FILLS_PAGE:
            return rows
        last = max(int(f['time']) for f in page)
        if last <= start_ms:
            break
        start_ms = last
    raise ValueError('too many fills to read them all')


def first_fill_ms(fills: List[dict], oids) -> Optional[int]:
    """Time of the first fill of any of the order ids, or None."""
    wanted = {str(o) for o in oids if o is not None}
    return min((int(f['time']) for f in fills if str(f.get('oid')) in wanted), default=None)


def entry_average(fills: List[dict], coin: str, side: str, oids) -> Optional[tuple]:
    """(size, average price) of the entry-side fills of OUR entry order ids, or None when the fills hold none.
    ValueError on one that cannot be read."""
    entry_side = 'B' if str(side).upper() in ('BUY', 'LONG') else 'A'
    wanted = {str(o) for o in oids if o is not None}
    size = notional = 0.0
    for f in fills:
        if f.get('coin') != coin or f.get('side') != entry_side or str(f.get('oid')) not in wanted:
            continue
        try:
            sz, px = float(f['sz']), float(f['px'])
        except (KeyError, TypeError) as e:
            raise ValueError('unreadable fill: %s' % str(f)[:200]) from e
        size += sz
        notional += sz * px
    return (size, notional / size) if size > 0 else None


def zero_crossing_ms(fills: List[dict], coin: str, side: str, quantity: float, after_ms: int) -> Optional[int]:
    """Time of the first exit-side fill from after_ms on that took the account's `coin` position to zero or past it,
    or None (the fill's startPosition is HL's own count). Fills after it are not the row's. after_ms must be a real
    fill of OUR entry: from any earlier time, the customer's own previous position would look like our exit."""
    sign = 1 if str(side).upper() in ('BUY', 'LONG') else -1
    exit_side = 'A' if sign > 0 else 'B'
    crossed = []
    for f in fills:
        if f.get('coin') != coin or f.get('side') != exit_side:
            continue
        try:
            when = int(f['time'])
            if when < after_ms:
                continue
            start, sz = float(f['startPosition']) * sign, float(f['sz'])
        except (KeyError, TypeError) as e:
            raise ValueError('unreadable fill: %s' % str(f)[:200]) from e
        if start > 0 and start - sz <= quantity * 1e-6:
            crossed.append(when)
    return min(crossed, default=None)


def exit_evidence(fills: List[dict], coin: str, side: str, quantity: float, after_ms: Optional[int],
                  exit_oids=None) -> Optional[ExitEvidence]:
    """The row's exit: closing fills of `coin` on the exit side, from after_ms (None = any time; then pass
    exit_oids), of exit_oids only when given, in time order, up to `quantity` (the last one pro rata). None when
    there is none. ValueError on a fill of the coin that cannot be read (nothing may be recorded from it)."""
    sign = 1 if str(side).upper() in ('BUY', 'LONG') else -1
    exit_side = 'A' if sign > 0 else 'B'
    wanted = None if exit_oids is None else {str(o) for o in exit_oids}
    mine = []
    for f in fills:
        if f.get('coin') != coin or f.get('side') != exit_side:
            continue
        if wanted is not None and str(f.get('oid')) not in wanted:
            continue
        try:
            row = (int(f['time']), int(f.get('tid') or 0), float(f['sz']), float(f['px']),
                   float(f['closedPnl']), float(f['startPosition']))
        except (KeyError, TypeError) as e:
            raise ValueError('unreadable fill: %s' % str(f)[:200]) from e
        if after_ms is None or row[0] >= after_ms:
            mine.append(row)
    size = notional = pnl = 0.0
    for _, _, sz, px, closed_pnl, start_position in sorted(mine):
        closing = min(sz, max(0.0, start_position * sign))   # a fill that only opens the other side closes nothing
        take = min(closing, quantity - size)
        if take <= 0:
            continue
        size += take
        notional += take * px
        pnl += closed_pnl * take / closing
    if size <= 0:
        return None
    return ExitEvidence(size, notional / size, pnl, size >= quantity * (1 - 1e-6))


# ==================== Our own exit fills (parity spec 1.13) ====================

EXIT_LEGS = (hl_orders.Leg.SL, hl_orders.Leg.TP, hl_orders.Leg.CLOSE)


@dataclass(frozen=True)
class OwnExit:
    """What OUR orders have closed of one row. A customer's own fills are never in it."""
    legs: float                        # by its SL / TP orders (not in close_fill_qty)
    evidence: Optional[ExitEvidence]   # by every order of ours, CLOSE orders included
    unread: bool                       # an exit-side order could not be identified yet: the figures are a floor
    gave_up: tuple = ()                # oids HL knew no order for during UNKNOWN_OID_S: counted as not ours
    oids: frozenset = frozenset()      # the exit-side order ids identified as ours


def own_exit(info, wallet: str, coin: str, row: dict, fills: List[dict], cache: dict,
             source: str = 'monitor') -> OwnExit:
    """Blocking. An exit fill is ours when its order id is the row's sl_order_id / tp_order_id, or its client order
    id names this row and an exit leg (from the fill, else orderStatus by oid: cached, at most OWNER_LOOKUPS a call)."""
    recorded = {follower_guard.real_oid(row.get(k)) for k in ('sl_order_id', 'tp_order_id')} - {None}
    exit_side = 'A' if follower_guard.row_side(row) > 0 else 'B'
    after = first_fill_ms(fills, [str(row.get('entry_order_id') or '')])
    if after is None:     # opened_at may be later than an exit that already fired (promotion / recovery move it)
        opened = follower_guard.row_ts(row.get('opened_at'))
        after = 0 if opened is None else int(opened * 1000) - OWNER_LOOKBACK_MS
    mine, legs, unread, budget, gave_up = set(), set(), False, OWNER_LOOKUPS, []
    for f in fills:
        if f.get('coin') != coin or f.get('side') != exit_side or int(f.get('time') or 0) < after:
            continue
        oid = str(f.get('oid'))
        if oid in recorded:
            mine.add(oid)
            legs.add(oid)
            continue
        if oid in mine:
            continue
        if f.get('cloid'):
            parts = hl_orders.parse_cloid(f.get('cloid'))
        elif oid in cache:
            parts = cache[oid]
        elif budget:
            budget -= 1
            try:
                hl_rate.charge(hl_orders.W_ORDER_STATUS, source)
                reply = info.query_order_by_oid(wallet, int(oid))
                if reply.get('status') == 'unknownOid':
                    # a fill always has an order: HL lags. Unread until the same oid is still unknown much later
                    first = cache.setdefault(('unknown', wallet, oid), _clock())
                    if _clock() - first < UNKNOWN_OID_S:
                        unread = True
                        continue
                    cache[oid] = None
                    gave_up.append(oid)
                    continue
                order = reply['order']['order']
                if str(order['oid']) != oid:
                    raise ValueError('another order answered')
            except Exception as e:
                logger.warning('orderStatus of oid %s unreadable: %r', oid, e)
                unread = True
                continue
            if len(cache) >= OWNER_CACHE_MAX:
                cache.clear()
            parts = cache[oid] = hl_orders.parse_cloid(order.get('cloid'))
        else:
            unread = True
            continue
        if parts is not None and parts.position_id == row['id'] and parts.leg in EXIT_LEGS:
            mine.add(oid)
            if parts.leg != hl_orders.Leg.CLOSE:
                legs.add(oid)

    def of(oids):
        if not oids:
            return None
        return exit_evidence(fills, coin, row['side'], float(row['quantity']), None, exit_oids=oids)
    leg_evidence = of(legs)
    return OwnExit(leg_evidence.quantity if leg_evidence else 0.0, of(mine), unread, tuple(gave_up),
                   frozenset(mine))


# ==================== What is left of our share (one rule for monitor, guardian and CLOSE job) ====================

def _lot(info, coin: str, source: str) -> float:
    hl_rate.charge(hl_rate.W_META, source)
    decimals = next(int(a['szDecimals']) for a in info.meta()['universe'] if a['name'] == coin)
    return 10.0 ** -decimals


def our_quantity(info, wallet: str, coin: str, row: dict, fills: List[dict], source: str = 'monitor') -> float:
    """Blocking. The row's size is what our entry order filled: up from the row's figure as soon as the fills show
    more; down only when orderStatus says the entry order is no longer open (a failed read raises: the fills are
    then judged unreadable). A 'filled' entry whose fills add up to less than HL says it filled (origSz less what
    is left of it, as a partial IOC reports) is an incomplete read and raises too."""
    qty = float(row.get('quantity') or 0)
    entry = str(row.get('entry_order_id') or '')
    found = entry_average(fills, coin, row['side'], [entry]) if entry.isdigit() else None
    if found is None:
        return qty
    if found[0] >= qty * (1 - 1e-9):
        return max(qty, found[0])
    hl_rate.charge(hl_orders.W_ORDER_STATUS, source)
    reply = info.query_order_by_oid(wallet, int(entry))
    if reply.get('status') == 'unknownOid' or reply['order']['status'] == 'open':
        return qty
    if reply['order']['status'] == 'filled':
        order = reply['order']['order']
        short = float(order['origSz']) - float(order['sz']) - found[0]
        if short > 1e-9 and short > _lot(info, coin, source) / 2:
            raise ValueError('entry order %s filled more than its readable fills add up to' % entry)
    return found[0]


def share_view(info, wallet: str, coin: str, row: dict, fills: List[dict], anchor: Optional[int],
               source: str = 'monitor') -> tuple:
    """Blocking. (row with our entry's size, the fills up to our share's end, over). `anchor`: a real fill of OUR
    entry (None = unknown, then nothing is cut). `over`: the position went through zero after it, so our share is
    closed whatever else can or cannot be read, and later fills are not the row's."""
    view = dict(row, quantity=our_quantity(info, wallet, coin, row, fills, source))
    cut = None
    if anchor is not None:
        cut = zero_crossing_ms(fills, coin, row['side'], view['quantity'], anchor)
    if cut is not None:
        fills = [f for f in fills if int(f.get('time') or 0) <= cut]
    return view, fills, cut is not None


def exit_with_missing(fills: List[dict], coin: str, row: dict, own: OwnExit,
                      anchor: Optional[int]) -> Optional[ExitEvidence]:
    """Our own orders' exit, with ONLY the quantity they do not cover taken, in time order, from the fills after our
    entry that are not our orders (a customer closing by hand). With an exit order still unidentified: our own
    orders' fills alone, so a customer's sale is never billed in place of ours."""
    mine = own.evidence
    if own.unread or anchor is None or (mine is not None and mine.complete):
        return mine
    quantity = float(row['quantity'])
    have = mine.quantity if mine is not None else 0.0
    others = [f for f in fills if str(f.get('oid')) not in own.oids]
    rest = exit_evidence(others, coin, row['side'], quantity - have, anchor)
    if rest is None:
        return mine
    size = have + rest.quantity
    notional = rest.avg_price * rest.quantity + (mine.avg_price * have if mine is not None else 0.0)
    return ExitEvidence(size, notional / size, rest.closed_pnl + (mine.closed_pnl if mine is not None else 0.0),
                        size >= quantity * (1 - 1e-6))


def fills_window_start(row: dict) -> int:
    """Where a row's fills are read from (never a filter): a day before opened_at, which is the entry's time (or
    later: a promotion, a recovery or an old build's NOW() moves it forward by far less than that)."""
    opened = follower_guard.row_ts(row.get('opened_at'))
    return max(0, int(opened * 1000) - FILLS_WINDOW_MS) if opened else 0


# ==================== Recording (reusable; parity spec 1.9, 1.13) ====================

async def record_close(db_pool, position: dict, signal_id, exit_price: float, position_size: float,
                       profit_usd: float, exit_type: str, closed_at: datetime) -> str:
    """One transaction: end the open row, then the trade, the user totals and billing_cycle_start.
    'recorded'; 'not_open' (someone else ended the row: nothing written); 'duplicate' (a trade for this row exists:
    the row is ended, nothing is added). Raises when the transaction failed: the row is still open."""
    side = 'LONG' if str(position['side']).upper() in ('BUY', 'LONG') else 'SHORT'
    entry_price = position['entry_fill_price']
    profit_percent = (exit_price - entry_price) / entry_price * 100 * (1 if side == 'LONG' else -1)
    opened_at = position.get('opened_at') or position.get('first_fill_at')
    profit_usd = round(profit_usd, 2)
    async with db_pool.acquire() as conn:
        async with conn.transaction():
            if await conn.fetchval(SQL_CLOSE_ROW, position['id']) is None:
                return 'not_open'
            added = await conn.fetchval(
                SQL_INSERT_TRADE, position['user_id'], str(signal_id) if signal_id else None,
                'trade_pos_%d' % position['id'], position.get('entry_order_id'), opened_at or closed_at, closed_at,
                position['symbol'], side, entry_price, exit_price, position_size, position.get('leverage', 1),
                profit_usd, profit_percent, exit_type, 0, 'Signal trade. P&L source: hyperliquid fills')
            if added is None:
                return 'duplicate'
            await conn.execute(SQL_USER_TOTALS, profit_usd, position['user_id'])
            if opened_at:
                await conn.execute(SQL_BILLING_START, position['user_id'], opened_at)
    return 'recorded'


class PositionMonitor:
    """
    Monitors positions and records actual P&L when they close.
    Hyperliquid version v3.0.
    """
    
    def __init__(self, db_pool):
        self.db_pool = db_pool
        self.logger = logger
        self.active_exchanges: Dict[str, tuple] = {}  # {api_key: ((encrypted key, wallet), (info, exchange, wallet))}
        self.info = None                              # built on first use, so a start during an outage retries
        self.base_url = constants.TESTNET_API_URL if USE_TESTNET else constants.MAINNET_API_URL
        self._pool = ThreadPoolExecutor(max_workers=HL_THREADS, thread_name_prefix='monitor-hl')
        self._clock = time.monotonic
        self._flat_since: Dict[int, float] = {}       # row id -> first flat read (memory: a restart only delays)
        self._alarmed: Dict[tuple, float] = {}
        self._share_seen: Dict[int, tuple] = {}       # row id -> (size seen, read again next tick, clock of read)
        self._owners: dict = {}                       # oid -> CloidParts or None (own_exit's cache)
        self._backoff = FillsBackoff()                # row id -> wait after an unreadable fills read
        self._read_fails: Dict[int, int] = {}         # row id -> position reads failed in a row
        self._cancel_unread: set = set()              # resting oids whose cloid could not be read: asked last
        self._legs_waiting: Dict[int, float] = {}     # row id -> first time its resting orders could not be read
        self._legs_backoff = FillsBackoff()           # row id -> wait before asking about its resting orders again
        self._ours_resting: Dict[int, set] = {}       # row id -> oids identified as ours, until proven gone
        self._last_scan: Optional[float] = None

    async def _hl(self, fn, *args, **kwargs):
        """A blocking SDK call on the monitor's own threads."""
        return await asyncio.get_running_loop().run_in_executor(self._pool, functools.partial(fn, *args, **kwargs))

    async def _alarm(self, code: str, api_key: str, message: str, context: Optional[Dict] = None,
                     level: str = 'error', key=None, mail: bool = True):
        """error_logs + admin mail (mail=False: the row only), once an hour per (code, key)."""
        now = self._clock()
        slot = (code, key)
        if slot in self._alarmed and now - self._alarmed[slot] < ALARM_EVERY_S:
            return
        self._alarmed[slot] = now
        self.logger.error(f"🚨 {code}: {message}")
        await log_error_to_db(self.db_pool, api_key, code, message, context)
        if mail:
            await notify_admin(title=f"{code} (HL)", details=dict(context or {}, Handling=message), level=level)

    async def _mail_once(self, code: str, details: Dict):
        """One admin mail an hour for `code`, whatever the number of rows."""
        now = self._clock()
        if now - self._alarmed.get((code, 'mail'), float('-inf')) < ALARM_EVERY_S:
            return
        self._alarmed[(code, 'mail')] = now
        await notify_admin(title=f"{code} (HL)", details=details, level='error')

    # ==================== Credential & Exchange Management ====================

    def decrypt_private_key(self, encrypted_key: str) -> Optional[str]:
        """Decrypt HL private key"""
        if not cipher or not encrypted_key:
            return None
        try:
            return cipher.decrypt(encrypted_key.encode()).decode()
        except Exception:
            return None

    async def _get_info(self):
        if self.info is None:
            hl_rate.charge(hl_rate.W_CTOR_UNCACHED, 'monitor')
            self.info = await self._hl(Info, self.base_url, skip_ws=True, timeout=HL_TIMEOUT_S)
        return self.info

    async def get_exchange(self, user_api_key: str, hl_private_key_encrypted: str,
                           hl_wallet_address: str = None) -> tuple:
        """(info, exchange, wallet_address), cached by (encrypted key, wallet). Raises CredentialError, or whatever
        building the client raised (tried again next cycle)."""
        stored = (hl_private_key_encrypted, hl_wallet_address)
        cached = self.active_exchanges.get(user_api_key)
        if cached is not None and cached[0] == stored:
            return cached[1]
        self.active_exchanges.pop(user_api_key, None)
        private_key = self.decrypt_private_key(hl_private_key_encrypted)
        if not private_key:
            raise CredentialError('missing or undecryptable HL key')
        info = await self._get_info()
        account = Account.from_key(private_key)
        # Main account address (what we query balances/positions for)
        wallet_address = hl_wallet_address or account.address
        kwargs = {'timeout': HL_TIMEOUT_S}
        if wallet_address.lower() != account.address.lower():
            kwargs['account_address'] = wallet_address
        hl_rate.charge(hl_rate.W_CTOR_UNCACHED, 'monitor')
        exchange = await self._hl(Exchange, account, self.base_url, **kwargs)
        result = (info, exchange, wallet_address)
        self.active_exchanges[user_api_key] = (stored, result)
        return result

    @staticmethod
    def get_base_symbol(symbol: str) -> str:
        """
        Extract base symbol for consistent matching.
        "ADA/USDT" → "ADA", "BTC/USDT" → "BTC", "ADA" → "ADA"
        """
        if not symbol:
            return ''
        base = symbol.upper()
        if '/' in base:
            base = base.split('/')[0]
        base = base.replace('PF_', '').replace('USD', '').replace('USDT', '')
        return base.strip()
    
    # ==================== Signal Matching ====================
    
    async def find_matching_signal(self, symbol: str, side: str, lookback_hours: int = 48) -> Optional[dict]:
        """
        Check if there's a Nike Rocket signal matching this trade.
        Only tracks/charges fees on copytraded positions. A failed read raises: it is not "no signal".
        """
        try:
            async with self.db_pool.acquire() as conn:
                symbol_base = self.get_base_symbol(symbol)
                
                action_map = {'long': 'BUY', 'short': 'SELL'}
                signal_action = action_map.get(side.lower(), side.upper())
                
                lookback_threshold = to_naive_utc(utc_now() - timedelta(hours=lookback_hours))
                
                signal = await conn.fetchrow("""
                    SELECT id, signal_id, symbol, action, created_at
                    FROM signals
                    WHERE UPPER(symbol) LIKE $1
                      AND UPPER(action) = UPPER($2)
                      AND created_at >= $3
                    ORDER BY created_at DESC
                    LIMIT 1
                """, f'%{symbol_base}%', signal_action, lookback_threshold)
                
                if signal:
                    self.logger.info(f"✅ Found matching signal: {signal['symbol']} {signal['action']}")
                    return dict(signal)
                else:
                    self.logger.info(f"⚠️ No matching signal for {symbol} {side} - likely manual trade")
                    return None
                    
        except Exception as e:
            self.logger.error(f"Error checking for matching signal: {e}")
            raise
    
    # ==================== Fill Recording ====================
    
    async def record_fill(self, user_id: int, fill: dict) -> Optional[bool]:
        """Record a single execution fill to position_fills table. None = it could not be stored."""
        try:
            # HL fills have different structure than CCXT
            fill_id = fill.get('tid') or fill.get('id') or f"{fill.get('oid', '')}_{fill.get('time', int(time.time() * 1000))}"
            order_id = fill.get('oid', '')
            
            async with self.db_pool.acquire() as conn:
                existing = await conn.fetchval(
                    "SELECT id FROM position_fills WHERE user_id = $1 AND fill_id = $2",
                    user_id, str(fill_id)
                )
                
                if existing:
                    return False
                
                # Parse timestamp
                fill_timestamp = None
                ts = fill.get('time', 0)
                if isinstance(ts, (int, float)):
                    fill_timestamp = datetime.utcfromtimestamp(ts / 1000) if ts > 1e12 else datetime.utcfromtimestamp(ts)
                
                price = float(fill.get('px', 0))
                quantity = float(fill.get('sz', 0))
                side_str = fill.get('side', 'unknown')
                coin = fill.get('coin', 'UNKNOWN')
                
                await conn.execute("""
                    INSERT INTO position_fills 
                    (user_id, hl_order_id, fill_id, symbol, side, price, quantity, cost, fill_timestamp, source)
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                    ON CONFLICT (user_id, fill_id) DO NOTHING
                """,
                    user_id,
                    str(order_id),
                    str(fill_id),
                    coin,
                    side_str.lower() if side_str else 'unknown',
                    price,
                    quantity,
                    price * quantity,
                    fill_timestamp,
                    'hl_api'
                )
                
                self.logger.info(f"   📝 Fill recorded: {coin} {side_str} {quantity} @ ${price:.4f}")
                return True
                
        except Exception as e:
            self.logger.error(f"   Failed to record fill: {e}")
            return None
    
    # ==================== Exchange History Scanning ====================
    
    async def scan_exchange_fills(self, user_info: dict) -> List[dict]:
        """Record the fills since the user's last stored one (an audit trail, not the billing source)."""
        user_short = user_info['api_key'][:15] + "..."

        try:
            info, _, wallet_address = await self.get_exchange(
                user_info['api_key'], user_info['hl_private_key_encrypted'], user_info.get('hl_wallet_address'))

            last = user_info.get('last_fill')
            if last is not None:
                start_ms = int(last.replace(tzinfo=timezone.utc).timestamp() * 1000) - SCAN_OVERLAP_MS
            else:
                start_ms = int((time.time() - FILL_LOOKBACK_HOURS * 3600) * 1000)

            if not await hl_rate.acquire_background(hl_rate.W_USER_FILLS, 'monitor', max_wait_s=SCAN_BUDGET_WAIT_S):
                return []
            fills = await self._hl(info.user_fills_by_time, wallet_address, start_ms)
            if not isinstance(fills, list):
                raise ValueError('unrecognised fills reply')
            hl_rate.charge(hl_rate.extra_fill_weight(fills), 'monitor')

            new_fills = []
            for fill in sorted(fills, key=lambda f: f.get('time', 0)):
                was_new = await self.record_fill(user_info['id'], fill)
                if was_new is None:
                    break          # the next scan starts at the last stored fill, so nothing after a gap is stored
                if was_new:
                    new_fills.append(fill)

            if new_fills:
                self.logger.info(f"⚡ {user_short}: Recorded {len(new_fills)} new fills")

            return new_fills

        except Exception as e:
            self.logger.warning(f"Could not scan fills for {user_short}: {e}")
            return []

    # ==================== Position Monitoring ====================
    
    async def get_scan_users(self) -> list:
        """Users whose fills are audited: an active row, or one ended in the last hour"""
        async with self.db_pool.acquire() as conn:
            return [dict(row) for row in await conn.fetch(SQL_SCAN_USERS)]
    
    async def get_open_positions(self) -> list:
        """Fetch all open positions from database"""
        async with self.db_pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT 
                    op.id,
                    op.user_id,
                    op.signal_id,
                    op.entry_order_id,
                    op.entry_cloids,
                    op.tp_order_id,
                    op.sl_order_id,
                    op.symbol,
                    op.hl_coin,
                    op.kind,
                    op.side,
                    op.quantity,
                    op.close_fill_qty,
                    op.leverage,
                    op.entry_fill_price,
                    op.target_tp,
                    op.target_sl,
                    op.opened_at,
                    op.first_fill_at,
                    op.last_fill_at,
                    u.api_key as user_api_key,
                    u.hl_private_key_encrypted,
                    u.hl_wallet_address,
                    u.fee_tier
                FROM open_positions op
                JOIN follower_users u ON op.user_id = u.id
                WHERE op.status = 'open'
            """)
            return [dict(row) for row in rows]
    
    async def read_size(self, info, wallet_address: str, coin: str) -> float:
        """The signed `coin` position (0 = flat). Raises on a failed or unrecognised read (coin_szi)."""
        hl_rate.charge(hl_rate.W_USER_STATE, 'monitor')
        return coin_szi(await self._hl(info.user_state, wallet_address), coin)

    async def _time_exit_label(self, position: dict) -> Optional[str]:
        """T1 CLOSE (spec 19.6): 'TIME' / 'LEADER' when execute_close wrote the hint and its own close filled
        (close_job_fill_qty > 0; close_fill_qty also counts guardian and entry-path sales); 'DEFER' while that close is still running with no fill recorded, or when the read
        failed; None otherwise (distance label as before)."""
        try:
            async with self.db_pool.acquire() as conn:
                row = await conn.fetchrow(SQL_EXIT_LABEL, position['id'])
        except Exception as e:
            self.logger.warning(f"⚠️ exit_hint read failed for position {position.get('id')}: {e}")
            return 'DEFER'
        if not row:
            return 'DEFER'
        row = dict(row)
        if row['exit_hint'] not in ('TIME', 'LEADER'):
            return None
        try:
            filled = float(row['close_job_fill_qty'] or 0)
        except (TypeError, ValueError):
            filled = 0.0
        if filled > 0:
            return row['exit_hint']                       # 'TIME' (168 h exit) or 'LEADER' (the leader exited)
        if row.get('job_busy') or follower_guard.is_inflight(position.get('user_id')):
            return 'DEFER'
        return None

    async def _entry_anchor(self, info, wallet: str, position: dict, fills: List[dict]) -> tuple:
        """(when our entry began, our entry order ids, exact). The time: the first fill of entry_order_id (or of its
        entry cloid) - exact - else the pre-row time, else None. Never opened_at: promotion and recovery move it past
        an SL that already fired. Raises when an entry cloid cannot be read: nothing is decided on a guess."""
        entry_id = str(position.get('entry_order_id') or '')
        oids = [entry_id]
        anchor = first_fill_ms(fills, oids)
        if not entry_id.isdigit() and position.get('entry_cloids'):
            oids = []
            for sequence in (1, 2, 3):
                cloid = hl_orders.make_cloid(hl_orders.Leg.ENTRY, position['id'], sequence)
                found = await self._hl(hl_orders.resolve, info, wallet, cloid, None, source='monitor')
                # 'unknownOid' (an attempt never sent) is an answer here; a failed read is not
                if found.state == hl_orders.State.UNKNOWN and found.oid is None and not found.unknown_oid:
                    raise ValueError('an entry order cannot be read')
                oids.append(found.oid)
            anchor = first_fill_ms(fills, oids)
        exact = anchor is not None
        if anchor is None and position.get('signal_id') is not None:
            async with self.db_pool.acquire() as conn:
                stamped = await conn.fetchval(SQL_PRE_ROW_TIME, position['signal_id'], position['user_id'])
            if stamped is not None:
                anchor = int(stamped.replace(tzinfo=timezone.utc).timestamp() * 1000) - CLOCK_SKEW_MS
        return anchor, oids, exact

    async def _read_exit(self, info, wallet: str, coin: str, position: dict) -> tuple:
        """(row with our entry's size, fills, entry anchor, entry order ids, OwnExit, over), see share_view. Raises
        when the fills or our entry could not be read."""
        fills = await self._hl(fetch_fills, info, wallet, fills_window_start(position))
        anchor, oids, exact = await self._entry_anchor(info, wallet, position, fills)
        position, fills, over = await self._hl(share_view, info, wallet, coin, position, fills,
                                               anchor if exact else None)
        own = await self._hl(own_exit, info, wallet, coin, position, fills, self._owners)
        if own.gave_up:
            await self._alarm('MONITOR_EXIT_UNIDENTIFIED', position['user_api_key'],
                              f'Hyperliquid knows no order for exit fills of {list(own.gave_up)[:5]} after 10 min: '
                              'counted as not ours; check the account',
                              {'position_id': position['id'], 'coin': coin}, key=position['id'])
        return position, fills, anchor, oids, own, over

    def _priced(self, position: dict, coin: str, fills: List[dict], entry_oids) -> dict:
        """The row with entry_fill_price = the average of OUR entry order's fills; the row's own price only when
        those cannot be read."""
        found = entry_average(fills, coin, position['side'], entry_oids)
        if found is None:
            self.logger.warning(f"⚠️ position {position['id']}: our entry fills are not readable - "
                                f"P&L measured from the row's price {position.get('entry_fill_price')}")
            return position
        return dict(position, entry_fill_price=found[1])

    async def _cancel_legs(self, info, wallet: str, exchange, coin: str, position: dict) -> tuple:
        """Cancel every resting order of a row that is over: the recorded legs and whatever rests under a client order
        id naming this row. An order is gone when a verified cancel succeeded or a successful listing no longer holds
        it (HL drops reduce-only triggers itself). An oid once identified as ours is remembered: a later failed read
        never makes it unread or gone. Returns (ours not proven gone, everything on the coin was read)."""
        row_id = position['id']
        ours = self._ours_resting.get(row_id)
        if ours is None:
            ours = self._ours_resting[row_id] = {follower_guard.real_oid(position.get(k))
                                                 for k in ('sl_order_id', 'tp_order_id')} - {None}
        try:
            hl_rate.charge(hl_rate.W_FRONTEND_OPEN_ORDERS, 'monitor')
            listed = await self._hl(info.frontend_open_orders, wallet)
            if not isinstance(listed, list) or not all(isinstance(o, dict) and o.get('oid') is not None
                                                       for o in listed):
                raise ValueError('unrecognised open orders reply')
            present = {str(o['oid']) for o in listed}
            resting = [o for o in listed if o.get('coin') == coin and o.get('reduceOnly')]
        except Exception as e:
            self.logger.warning(f"⚠️ resting orders of position {row_id} could not be listed: {e}")
            present, resting = None, []
        read = present is not None
        if read:
            ours &= present
            found, read = await self._named_oids(info, wallet, row_id, resting, ours)
            ours |= found
        for oid in sorted(ours):
            if await cancel_order_verified(exchange, coin, oid, 'order of a closed position', executor=self._pool,
                                           source='monitor'):
                ours.discard(oid)
        if ours or not read:
            await self._alarm('MONITOR_LEG_LEFT', position['user_api_key'],
                              f'orders of this row are not proven gone (ours, still to cancel: {sorted(ours)}; all '
                              f'orders read: {read}): they block later entries; cancel them by hand',
                              {'position_id': row_id, 'coin': coin, 'oids': sorted(ours)}, key=row_id)
        return sorted(ours), read

    async def _named_oids(self, info, wallet: str, row_id: int, resting: list, known: set) -> tuple:
        """(oids of the listed reduce-only orders whose cloid names THIS row, all of them identified). The cloid from
        the listing, else orderStatus by oid: cached, at most OWNER_LOOKUPS a call."""
        found, read, budget = set(), True, OWNER_LOOKUPS
        for o in sorted(resting, key=lambda o: str(o.get('oid')) in self._cancel_unread):
            oid = str(o.get('oid'))
            if oid in known:
                continue
            if o.get('cloid'):
                parts = hl_orders.parse_cloid(o.get('cloid'))
            elif oid in self._owners:
                parts = self._owners[oid]
            elif budget:
                budget -= 1
                try:
                    hl_rate.charge(hl_orders.W_ORDER_STATUS, 'monitor')
                    order = (await self._hl(info.query_order_by_oid, wallet, int(oid)))['order']['order']
                    if str(order['oid']) != oid:
                        raise ValueError('another order answered')
                except Exception as e:                       # 'unknownOid' too: a resting order has a status
                    logger.warning('orderStatus of resting oid %s unreadable: %r', oid, e)
                    self._cancel_unread.add(oid)
                    read = False
                    continue
                if len(self._owners) >= OWNER_CACHE_MAX:
                    self._owners.clear()
                    self._cancel_unread.clear()
                self._cancel_unread.discard(oid)
                parts = self._owners[oid] = hl_orders.parse_cloid(order.get('cloid'))
            else:
                read = False
                continue
            if parts is not None and parts.position_id == row_id:
                found.add(oid)
        return found, read

    async def _clear_legs(self, info, wallet: str, exchange, coin: str, position: dict, *, flat: bool) -> bool:
        """_cancel_legs, then: may the row end? Yes once nothing of ours is left and everything was read. Otherwise it
        is retried with a back-off. While the customer still holds the coin nothing else releases it (a leg of ours
        would sell their units). On a FLAT coin, after LEG_WAIT_S it ends anyway, with a critical alarm: a revoked
        key must not keep a trade unrecorded, and a leftover order blocks later entries visibly."""
        row_id, now = position['id'], self._clock()
        if not flat:
            self._legs_waiting.pop(row_id, None)
        ours, read = await self._cancel_legs(info, wallet, exchange, coin, position)
        if ours or not read:
            if not flat or now - self._legs_waiting.setdefault(row_id, now) < LEG_WAIT_S:
                self._legs_backoff.failed(row_id, now)
                return False
            await self._alarm('MONITOR_LEG_LEFT', position['user_api_key'],
                              f'recording the trade although orders may still rest (ours: {ours}; all read: {read}): '
                              'cancel them by hand',
                              {'position_id': row_id, 'coin': coin, 'oids': ours}, key=(row_id, 'released'))
        self._legs_waiting.pop(row_id, None)
        self._legs_backoff.ok(row_id)
        return True

    async def _end_row(self, position: dict, status: str) -> bool:
        async with self.db_pool.acquire() as conn:
            return await conn.fetchval(SQL_END_ROW, position['id'], status) is not None

    async def _needs_review(self, info, wallet: str, exchange, coin: str, position: dict, why: str, *,
                            flat: bool = True):
        if not await self._clear_legs(info, wallet, exchange, coin, position, flat=flat):
            return
        if is_hold(position):          # first: a crash in between leaves a sit-out and an open row, seen again
            await self._hold_sitout(position, 'NEEDS_REVIEW')
        if await self._end_row(position, 'needs_review'):
            await self._alarm('MONITOR_NEEDS_REVIEW', position['user_api_key'],
                              f'{why}: the row is needs_review and nothing was recorded or billed',
                              {'position_id': position['id'], 'coin': coin}, key=position['id'])

    async def _hold_sitout(self, position: dict, reason: str):
        """This leader trade is over for this user: no re-offer enters it again. Never raises (the ended row blocks a
        re-entry too)."""
        try:
            async with self.db_pool.acquire() as conn:
                await conn.execute(SQL_SITOUT, position['user_id'], position.get('signal_id'), reason)
        except Exception as e:
            await self._alarm('HOLD_SITOUT_FAILED', position['user_api_key'],
                              f'the sit-out ({reason}) was not written: {str(e)[:150]}',
                              {'position_id': position['id']}, key=position['id'])

    async def _review_unexplained_hold(self, info, wallet: str, exchange, coin: str, position: dict, *, flat: bool):
        await self._needs_review(info, wallet, exchange, coin, position,
                                 "the hold's exit is neither at its stop nor the leader's close", flat=flat)

    @staticmethod
    def _exit_type(position: dict, hint: Optional[str], exit_price: float) -> str:
        if hint in ('TIME', 'LEADER'):
            return hint
        if position.get('target_tp') is None or position.get('target_sl') is None:
            return 'UNKNOWN'
        near_tp = abs(exit_price - position['target_tp']) < abs(exit_price - position['target_sl'])
        return 'TP' if near_tp else 'SL'

    async def _check_own_share(self, info, exchange, wallet: str, coin: str, position: dict, szi: float):
        """1.13: the coin is not flat, but our share may be over: our own orders closed all of it (the rest is the
        customer's), or the position went through zero after our entry (what is there now is theirs). Fills are read
        when the size moved (and once more, fills can lag), when a CLOSE filled, and every SHARE_RECHECK_S. Then:
        cancel our other orders, record from the fills, end the row."""
        row_id, key = position['id'], position['user_api_key']
        context = {'position_id': row_id, 'coin': coin}
        qty = float(position.get('quantity') or 0)
        closed = float(position.get('close_fill_qty') or 0)
        if qty <= 0 or not position.get('signal_id'):
            return
        sign = follower_guard.row_side(position)
        size, now = (szi, closed), self._clock()
        seen = self._share_seen.get(row_id)
        if seen is None:
            if abs(szi * sign - qty) <= qty * 1e-6 and not closed:
                self._share_seen[row_id] = (size, False, now)
                return
        elif seen[0] == size and not seen[1] and now - seen[2] < SHARE_RECHECK_S:
            return
        if self._backoff.waiting(row_id, now) or self._legs_backoff.waiting(row_id, now):
            return
        try:
            position, fills, anchor, entry_oids, own, over = await self._read_exit(info, wallet, coin, position)
            qty = float(position['quantity'])
            evidence = own.evidence
            proven = evidence is not None and evidence.complete
            if not proven and over and not own.unread:
                evidence = exit_with_missing(fills, coin, position, own, anchor)
                proven = evidence is not None
            position = self._priced(position, coin, fills, entry_oids)
        except Exception as e:
            self._backoff.failed(row_id, now)
            self._share_seen[row_id] = (size, True, now)
            await self._alarm('MONITOR_FILLS_UNREADABLE', key,
                              f'exit fills could not be read ({type(e).__name__}: {str(e)[:150]}): row left open',
                              context, key=row_id)
            return
        self._backoff.ok(row_id)
        again = seen is None or seen[0] != size or own.unread or (not proven and closed >= qty)
        self._share_seen[row_id] = (size, again, now)
        if not proven:
            if over:      # what is on the coin now is theirs: our resting legs would sell it, recorded later
                await self._clear_legs(info, wallet, exchange, coin, position, flat=False)
            return
        self._share_seen[row_id] = (size, True, now)          # until the row has ended
        hint = await self._time_exit_label(position)
        if hint == 'DEFER' or follower_guard.is_inflight(position.get('user_id')):
            return
        if not position.get('entry_fill_price'):
            return await self._needs_review(info, wallet, exchange, coin, position, 'no entry price on the row',
                                            flat=False)
        if is_hold(position) and hold_exit_type(position, hint, evidence.avg_price) is None:
            return await self._review_unexplained_hold(info, wallet, exchange, coin, position, flat=False)
        # first: a leg of ours left resting on a coin they still hold would sell their units
        if not await self._clear_legs(info, wallet, exchange, coin, position, flat=False):
            return
        if await self._record(position, position['signal_id'], evidence, hint, coin) is not None:
            self._share_seen.pop(row_id, None)

    async def _record(self, position: dict, signal_id, evidence: ExitEvidence, hint: Optional[str],
                      coin: str) -> Optional[str]:
        """record_close from our size and prices only: (exit average - our entry average) x size. HL's closedPnl is
        measured against an average that includes the customer's own units. None = the transaction failed."""
        row_id, key = position['id'], position['user_api_key']
        context = {'position_id': row_id, 'coin': coin}
        size = float(position['quantity']) if evidence.complete else evidence.quantity
        if not evidence.complete:
            await self._alarm('MONITOR_PARTIAL_EXIT', key,
                              f"the exit fills cover {evidence.quantity} of {position['quantity']}: recorded from "
                              'those fills only', context, key=row_id)
        profit = (evidence.avg_price - position['entry_fill_price']) * follower_guard.row_side(position) * size
        if is_hold(position):
            exit_type = hold_exit_type(position, hint, evidence.avg_price)
            if exit_type is None:                            # the tolerance changed under us: reviewed next round
                return None
            if exit_type == 'SL':
                await self._hold_sitout(position, 'STOPPED_OUT')
        else:
            exit_type = self._exit_type(position, hint, evidence.avg_price)
        try:
            result = await record_close(self.db_pool, position, signal_id, evidence.avg_price, size, profit,
                                        exit_type, datetime.utcnow())
        except Exception as e:
            self.logger.error(f"Error recording trade close: {e}")
            await log_error_to_db(self.db_pool, key, "TRADE_CLOSE_RECORD_ERROR", str(e),
                                  {"position_id": row_id, "symbol": position.get('symbol')})
            return None
        if result == 'duplicate':
            await self._alarm('MONITOR_DUPLICATE_TRADE', key,
                              'a trade for this row already exists: row ended, nothing added', context, key=row_id)
        elif result == 'recorded':
            emoji = "🟢" if profit >= 0 else "🔴"
            self.logger.info(f"{emoji} SIGNAL TRADE closed: {key[:15]}... {position['symbol']} "
                             f"@ ${evidence.avg_price:.4f} ({exit_type}) P&L ${profit:+.2f}")
        return result

    async def check_position(self, position: dict):
        """A row ends only on proof: two good flat reads then its exit fills, or (_check_own_share) our share proven
        over while the coin is not flat. Anything unreadable leaves the row, its legs and the books alone."""
        row_id = position['id']
        key = position['user_api_key']

        try:
            coin = position.get('hl_coin') or self.get_base_symbol(position['symbol'])
            try:
                info, exchange, wallet = await self.get_exchange(
                    key, position['hl_private_key_encrypted'], position.get('hl_wallet_address'))
                szi = await self.read_size(info, wallet, coin)
                if szi == 0:
                    await asyncio.sleep(FLAT_CONFIRM_GAP_S)
                    szi = await self.read_size(info, wallet, coin)
            except Exception as e:
                self._flat_since.pop(row_id, None)
                fails = self._read_fails[row_id] = self._read_fails.get(row_id, 0) + 1
                why = f'position could not be read ({type(e).__name__}: {str(e)[:150]}): row left open'
                context = {'position_id': row_id, 'coin': coin}
                await self._alarm('MONITOR_READ_FAILED', key, why, context, key=row_id, mail=False)
                if fails >= READ_FAIL_TICKS:
                    await self._mail_once('MONITOR_READ_FAILED', dict(context, Handling=why, Ticks=fails))
                return
            self._read_fails.pop(row_id, None)
            if szi != 0:
                self._flat_since.pop(row_id, None)
                self._legs_waiting.pop(row_id, None)      # the wait for resting orders is a flat phase's
                await self._check_own_share(info, exchange, wallet, coin, position, szi)
                return

            hint = await self._time_exit_label(position)
            if hint == 'DEFER':
                return

            side = 'LONG' if str(position['side']).upper() in ('BUY', 'LONG') else 'SHORT'
            if not position.get('entry_fill_price') or not position.get('quantity'):
                return await self._needs_review(info, wallet, exchange, coin, position,
                                                'no entry price or size on the row')

            signal_id = position.get('signal_id')
            if not signal_id and is_hold(position):         # never matched to a signal by symbol
                return await self._needs_review(info, wallet, exchange, coin, position, 'no signal on the hold row')
            if not signal_id:
                matching = await self.find_matching_signal(position['symbol'], side)
                if not matching:
                    self.logger.info(f"⏭️ SKIPPING manual trade: {position['symbol']} {side}")
                    if await self._clear_legs(info, wallet, exchange, coin, position, flat=True):
                        await self._end_row(position, 'closed_manual')
                    return
                signal_id = matching.get('signal_id') or matching.get('id')

            now = self._clock()
            if self._backoff.waiting(row_id, now) or self._legs_backoff.waiting(row_id, now):
                return
            try:
                position, fills, anchor, entry_oids, own, _ = await self._read_exit(info, wallet, coin, position)
                evidence = exit_with_missing(fills, coin, position, own, anchor)
                position = self._priced(position, coin, fills, entry_oids)
            except Exception as e:
                self._flat_since.pop(row_id, None)
                self._backoff.failed(row_id, now)
                await self._alarm('MONITOR_FILLS_UNREADABLE', key,
                                  f'exit fills could not be read ({type(e).__name__}: {str(e)[:150]}): row left open',
                                  {'position_id': row_id, 'coin': coin}, key=row_id)
                return
            self._backoff.ok(row_id)

            if evidence is None or not evidence.complete:
                if self._clock() - self._flat_since.setdefault(row_id, self._clock()) < NO_EXIT_FILL_S:
                    return
                if own.unread:
                    return await self._alarm('MONITOR_FILLS_UNREADABLE', key,
                                             'flat, but an exit order cannot be identified: row left open',
                                             {'position_id': row_id, 'coin': coin}, key=row_id)
                if evidence is None:
                    return await self._needs_review(info, wallet, exchange, coin, position,
                                                    'flat for 10 min with no exit fill after our entry')

            if is_hold(position) and hold_exit_type(position, hint, evidence.avg_price) is None:
                return await self._review_unexplained_hold(info, wallet, exchange, coin, position, flat=True)
            if not await self._clear_legs(info, wallet, exchange, coin, position, flat=True):
                return
            if await self._record(position, signal_id, evidence, hint, coin) is not None:
                self._flat_since.pop(row_id, None)

        except Exception as e:
            self.logger.error(f"❌ Error checking position {row_id}: {e}")
            import traceback
            traceback.print_exc()

    async def check_all_positions(self):
        """
        Check all open positions; every SCAN_EVERY_S also scan for new fills.
        SCALED: Parallel batch execution (50 per batch).
        """
        BATCH_SIZE = 50
        BATCH_DELAY = 0.1
        
        positions = await self.get_open_positions()
        
        if positions:
            positions_list = list(positions)
            random.shuffle(positions_list)
            
            self.logger.debug(f"📊 Checking {len(positions_list)} open positions...")
            
            for i in range(0, len(positions_list), BATCH_SIZE):
                batch = positions_list[i:i + BATCH_SIZE]
                await asyncio.gather(*[self.check_position(p) for p in batch], return_exceptions=True)
                if i + BATCH_SIZE < len(positions_list):
                    await asyncio.sleep(BATCH_DELAY)
        
        # Audit trail of fills, every 5 minutes, only for users with a current or just-ended row
        if self._last_scan is None or self._clock() - self._last_scan >= SCAN_EVERY_S:
            self._last_scan = self._clock()
            for user in await self.get_scan_users():
                await self.scan_exchange_fills(user)

    async def wait_for_venue(self):
        """Build the Info client, retrying at 10, 20, 40 ... 300 s: the task never ends because HL was down."""
        delay = 10
        while True:
            try:
                await self._get_info()
                return
            except Exception as e:
                await self._alarm('MONITOR_START_FAILED', 'system',
                                  f'Hyperliquid client could not be built ({str(e)[:150]}): retrying', key='start')
                await asyncio.sleep(delay)
                delay = min(delay * 2, STARTUP_DELAY_MAX_S)

    async def run(self):
        """Main loop - checks positions every 60 seconds"""
        self.logger.info("=" * 60)
        self.logger.info("📊 POSITION MONITOR v1.0 (HYPERLIQUID) STARTED")
        self.logger.info("=" * 60)
        self.logger.info(f"🔄 Check interval: {CHECK_INTERVAL_SECONDS} seconds")
        self.logger.info(f"📅 30-Day Rolling Billing")
        self.logger.info("=" * 60)
        
        await self.wait_for_venue()

        check_count = 0
        db_failures, down_since, mailed = 0, None, False
        last_status_log = datetime.now()

        while True:
            try:
                check_count += 1
                await self.check_all_positions()
                
                if (datetime.now() - last_status_log).total_seconds() >= 300:
                    positions = await self.get_open_positions()
                    self.logger.info(
                        f"💓 Monitor alive - Check #{check_count}, {len(positions)} positions"
                    )
                    last_status_log = datetime.now()
                
                db_failures, down_since, mailed = 0, None, False
                await asyncio.sleep(CHECK_INTERVAL_SECONDS)
                
            except asyncio.CancelledError:
                self.logger.info("🛑 Position monitor cancelled")
                break
                
            except Exception as e:
                self.logger.error(f"❌ Error in position monitor: {e}")
                import traceback
                traceback.print_exc()
                await log_error_to_db(self.db_pool, "system", "POSITION_MONITOR_LOOP_ERROR",
                    str(e), {"check_count": check_count})
                db_failures += 1
                down_since = self._clock() if down_since is None else down_since
                if not mailed and self._clock() - down_since >= DB_OUTAGE_MAIL_S:
                    mailed = True
                    await notify_admin(title="POSITION_MONITOR_DOWN (HL)",
                                       details={"Error": str(e)[:300],
                                                "Handling": "no position can be checked or recorded; retrying"},
                                       level="error")
                await asyncio.sleep(min(10 * 2 ** min(db_failures - 1, 5), STARTUP_DELAY_MAX_S))


async def start_position_monitor(db_pool):
    """Start the position monitor (call from main.py startup)"""
    await asyncio.sleep(40)
    
    logger.info("🚀 Starting HL position monitor...")
    
    monitor = PositionMonitor(db_pool)
    await monitor.run()
