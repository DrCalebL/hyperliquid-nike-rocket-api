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
SCAN_EVERY_S = 300.0
SCAN_OVERLAP_MS = 60_000
SCAN_BUDGET_WAIT_S = 60.0
FILLS_PAGE = 2000                    # HL's cap per user_fills_by_time answer
FILLS_MAX_PAGES = 5
FILLS_WINDOW_MS = 30 * 86_400_000    # how far before the row's opened_at its fills are read (never a filter)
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
    "/* t1c:exit_hint */ SELECT op.exit_hint, op.close_fill_qty, (SELECT 1 FROM close_jobs cj "
    "WHERE cj.position_id = op.id AND (cj.status = 'pending' OR (cj.status = 'done' AND "
    "cj.updated_at > NOW() - INTERVAL '180 seconds')) LIMIT 1) AS job_busy FROM open_positions op WHERE op.id = $1")
# the pre-row is written in the same transaction that stamps this, before the entry order is sent
SQL_PRE_ROW_TIME = (
    "/* mon:pre_row_time */ SELECT MIN(acknowledged_at) FROM signal_deliveries "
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
# fill audit trail: only users with an active row, or one ended in the last hour
SQL_SCAN_USERS = (
    "/* mon:scan_users */ SELECT u.id, u.api_key, u.hl_private_key_encrypted, u.hl_wallet_address, "
    "(SELECT MAX(pf.fill_timestamp) FROM position_fills pf WHERE pf.user_id = u.id) AS last_fill "
    "FROM follower_users u WHERE u.hl_private_key_encrypted IS NOT NULL AND EXISTS "
    "(SELECT 1 FROM open_positions op WHERE op.user_id = u.id AND (op.status IN ('open', 'needs_recovery') "
    "OR op.last_fill_at > NOW() - INTERVAL '1 hour'))")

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


class CredentialError(Exception):
    """The stored HL key is missing or cannot be decrypted."""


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
    mine, legs, unread, budget = set(), set(), False, OWNER_LOOKUPS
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
    return OwnExit(leg_evidence.quantity if leg_evidence else 0.0, of(mine), unread)


def fills_window_start(row: dict) -> int:
    """Where a row's fills are read from (never a filter)."""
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
        self._last_scan: Optional[float] = None

    async def _hl(self, fn, *args, **kwargs):
        """A blocking SDK call on the monitor's own threads."""
        return await asyncio.get_running_loop().run_in_executor(self._pool, functools.partial(fn, *args, **kwargs))

    async def _alarm(self, code: str, api_key: str, message: str, context: Optional[Dict] = None,
                     level: str = 'error', key=None):
        """error_logs + admin mail, once an hour per (code, key)."""
        now = self._clock()
        slot = (code, key)
        if slot in self._alarmed and now - self._alarmed[slot] < ALARM_EVERY_S:
            return
        self._alarmed[slot] = now
        self.logger.error(f"🚨 {code}: {message}")
        await log_error_to_db(self.db_pool, api_key, code, message, context)
        await notify_admin(title=f"{code} (HL)", details=dict(context or {}, Handling=message), level=level)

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
        """T1 CLOSE (spec 19.6): 'TIME' / 'LEADER' when execute_close wrote the hint and its close filled
        (close_fill_qty > 0); 'DEFER' while that close is still running with no fill recorded, or when the read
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
            filled = float(row['close_fill_qty'] or 0)
        except (TypeError, ValueError):
            filled = 0.0
        if filled > 0:
            return row['exit_hint']                       # 'TIME' (168 h exit) or 'LEADER' (the leader exited)
        if row.get('job_busy') or follower_guard.is_inflight(position.get('user_id')):
            return 'DEFER'
        return None

    async def _entry_anchor_ms(self, info, wallet: str, position: dict, fills: List[dict]) -> Optional[int]:
        """When our entry began: the first fill of entry_order_id (or of its entry cloid), else the pre-row time.
        Never opened_at: promotion and recovery move it past an SL that already fired."""
        entry_id = str(position.get('entry_order_id') or '')
        anchor = first_fill_ms(fills, [entry_id])
        if anchor is None and not entry_id.isdigit() and position.get('entry_cloids'):
            oids = []
            for sequence in (1, 2, 3):
                cloid = hl_orders.make_cloid(hl_orders.Leg.ENTRY, position['id'], sequence)
                found = await self._hl(hl_orders.resolve, info, wallet, cloid, None, source='monitor')
                oids.append(found.oid)
            anchor = first_fill_ms(fills, oids)
        if anchor is None and position.get('signal_id') is not None:
            async with self.db_pool.acquire() as conn:
                stamped = await conn.fetchval(SQL_PRE_ROW_TIME, position['signal_id'], position['user_id'])
            if stamped is not None:
                anchor = int(stamped.replace(tzinfo=timezone.utc).timestamp() * 1000) - CLOCK_SKEW_MS
        return anchor

    async def _read_exit(self, info, wallet: str, coin: str, position: dict) -> Optional[ExitEvidence]:
        """The row's exit evidence; None = the fills were read and hold none. Raises when they could not be read."""
        opened = position.get('opened_at')
        start_ms = max(0, int(opened.replace(tzinfo=timezone.utc).timestamp() * 1000) - FILLS_WINDOW_MS) if opened else 0
        fills = await self._hl(fetch_fills, info, wallet, start_ms)
        anchor = await self._entry_anchor_ms(info, wallet, position, fills)
        if anchor is None:
            return None
        return exit_evidence(fills, coin, position['side'], float(position['quantity']), anchor)

    async def _cancel_legs(self, exchange, coin: str, position: dict) -> bool:
        """Both recorded legs of a row that is over. A leg left resting blocks later entries: alarm. False then."""
        ok = True
        for key, label in (('sl_order_id', 'SL'), ('tp_order_id', 'TP')):
            oid = follower_guard.real_oid(position.get(key))
            if not oid:
                continue
            if not await cancel_order_verified(exchange, coin, oid, f'{label} of a closed position',
                                               executor=self._pool, source='monitor'):
                ok = False
                await self._alarm('MONITOR_LEG_LEFT', position['user_api_key'],
                                  f'{label} {oid} could not be cancelled: it blocks later entries; cancel it by hand',
                                  {'position_id': position['id'], 'coin': coin}, key=(position['id'], label))
        return ok

    async def _end_row(self, position: dict, status: str) -> bool:
        async with self.db_pool.acquire() as conn:
            return await conn.fetchval(SQL_END_ROW, position['id'], status) is not None

    async def _needs_review(self, exchange, coin: str, position: dict, why: str):
        await self._cancel_legs(exchange, coin, position)
        if await self._end_row(position, 'needs_review'):
            await self._alarm('MONITOR_NEEDS_REVIEW', position['user_api_key'],
                              f'{why}: the row is needs_review and nothing was recorded or billed',
                              {'position_id': position['id'], 'coin': coin}, key=position['id'])

    @staticmethod
    def _exit_type(position: dict, hint: Optional[str], exit_price: float) -> str:
        if hint in ('TIME', 'LEADER'):
            return hint
        if position.get('target_tp') is None or position.get('target_sl') is None:
            return 'UNKNOWN'
        near_tp = abs(exit_price - position['target_tp']) < abs(exit_price - position['target_sl'])
        return 'TP' if near_tp else 'SL'

    async def _check_own_share(self, info, exchange, wallet: str, coin: str, position: dict, szi: float):
        """1.13: the coin is not flat, but our own orders may have closed all of our share (the rest is the
        customer's). Fills are read when the size moved (and once more, fills can lag), when a CLOSE filled, and
        every SHARE_RECHECK_S. Then: cancel our other leg, record from our fills only, end the row."""
        row_id, key = position['id'], position['user_api_key']
        context = {'position_id': row_id, 'coin': coin}
        qty = float(position.get('quantity') or 0)
        closed = float(position.get('close_fill_qty') or 0)
        if qty <= 0 or not position.get('signal_id'):
            return
        size, now = (szi, closed), self._clock()
        seen = self._share_seen.get(row_id)
        if seen is None:
            if abs(abs(szi) - qty) <= qty * 1e-6 and not closed:
                self._share_seen[row_id] = (size, False, now)
                return
        elif seen[0] == size and not seen[1] and now - seen[2] < SHARE_RECHECK_S:
            return
        try:
            fills = await self._hl(fetch_fills, info, wallet, fills_window_start(position))
            own = await self._hl(own_exit, info, wallet, coin, position, fills, self._owners)
        except Exception as e:
            self._share_seen[row_id] = (size, True, now)
            await self._alarm('MONITOR_FILLS_UNREADABLE', key,
                              f'exit fills could not be read ({type(e).__name__}: {str(e)[:150]}): row left open',
                              context, key=row_id)
            return
        evidence = own.evidence
        proven = evidence is not None and evidence.complete
        again = seen is None or seen[0] != size or own.unread or (not proven and closed >= qty)
        self._share_seen[row_id] = (size, again, now)
        if not proven:
            return
        self._share_seen[row_id] = (size, True, now)          # until the row has ended
        hint = await self._time_exit_label(position)
        if hint == 'DEFER' or follower_guard.is_inflight(position.get('user_id')):
            return
        if not position.get('entry_fill_price'):
            return await self._needs_review(exchange, coin, position, 'no entry price on the row')
        # first: a leg of ours left resting on a coin they still hold would sell their units
        if not await self._cancel_legs(exchange, coin, position):
            return
        sign = follower_guard.row_side(position)
        # from our entry price: HL's closedPnl is measured against an average that includes the customer's units
        profit = (evidence.avg_price - position['entry_fill_price']) * sign * qty
        try:
            result = await record_close(self.db_pool, position, position['signal_id'], evidence.avg_price, qty,
                                        profit, self._exit_type(position, hint, evidence.avg_price),
                                        datetime.utcnow())
        except Exception as e:
            self.logger.error(f"Error recording trade close: {e}")
            await log_error_to_db(self.db_pool, key, "TRADE_CLOSE_RECORD_ERROR", str(e),
                                  {"position_id": row_id, "symbol": position.get('symbol')})
            return
        self._share_seen.pop(row_id, None)
        if result == 'duplicate':
            await self._alarm('MONITOR_DUPLICATE_TRADE', key,
                              'a trade for this row already exists: row ended, nothing added', context, key=row_id)
        elif result == 'recorded':
            self.logger.info(f"SIGNAL TRADE closed (their units stay): {key[:15]}... {position['symbol']} "
                             f"@ ${evidence.avg_price:.4f} P&L ${profit:+.2f}")

    async def check_position(self, position: dict):
        """A row ends only on proof: two good flat reads then its exit fills, or our own orders' fills reaching the
        row quantity (_check_own_share). Anything unreadable leaves the row, its legs and the books alone."""
        user_short = position['user_api_key'][:15] + "..."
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
                await self._alarm('MONITOR_READ_FAILED', key,
                                  f'position could not be read ({type(e).__name__}: {str(e)[:150]}): row left open',
                                  {'position_id': row_id, 'coin': coin}, key=row_id)
                return
            if szi != 0:
                self._flat_since.pop(row_id, None)
                await self._check_own_share(info, exchange, wallet, coin, position, szi)
                return

            hint = await self._time_exit_label(position)
            if hint == 'DEFER':
                return

            side = 'LONG' if str(position['side']).upper() in ('BUY', 'LONG') else 'SHORT'
            if not position.get('entry_fill_price') or not position.get('quantity'):
                return await self._needs_review(exchange, coin, position, 'no entry price or size on the row')

            signal_id = position.get('signal_id')
            if not signal_id:
                matching = await self.find_matching_signal(position['symbol'], side)
                if not matching:
                    self.logger.info(f"⏭️ SKIPPING manual trade: {position['symbol']} {side}")
                    await self._cancel_legs(exchange, coin, position)
                    await self._end_row(position, 'closed_manual')
                    return
                signal_id = matching.get('signal_id') or matching.get('id')

            try:
                evidence = await self._read_exit(info, wallet, coin, position)
            except Exception as e:
                self._flat_since.pop(row_id, None)
                await self._alarm('MONITOR_FILLS_UNREADABLE', key,
                                  f'exit fills could not be read ({type(e).__name__}: {str(e)[:150]}): row left open',
                                  {'position_id': row_id, 'coin': coin}, key=row_id)
                return

            if evidence is None or not evidence.complete:
                if self._clock() - self._flat_since.setdefault(row_id, self._clock()) < NO_EXIT_FILL_S:
                    return
                if evidence is None:
                    return await self._needs_review(exchange, coin, position,
                                                    'flat for 10 min with no exit fill after our entry')
                await self._alarm('MONITOR_PARTIAL_EXIT', key,
                                  f'flat for 10 min but the exit fills cover {evidence.quantity} of '
                                  f"{position['quantity']}: recorded from those fills only",
                                  {'position_id': row_id, 'coin': coin}, key=row_id)

            exit_price = evidence.avg_price
            exit_type = self._exit_type(position, hint, exit_price)

            await self._cancel_legs(exchange, coin, position)
            size = position['quantity'] if evidence.complete else evidence.quantity
            try:
                result = await record_close(self.db_pool, position, signal_id, exit_price, size,
                                            evidence.closed_pnl, exit_type, datetime.utcnow())
            except Exception as e:
                self.logger.error(f"Error recording trade close: {e}")
                await log_error_to_db(self.db_pool, key, "TRADE_CLOSE_RECORD_ERROR", str(e),
                                      {"position_id": row_id, "symbol": position.get('symbol')})
                return
            self._flat_since.pop(row_id, None)
            if result == 'duplicate':
                await self._alarm('MONITOR_DUPLICATE_TRADE', key,
                                  'a trade for this row already exists: row ended, nothing added',
                                  {'position_id': row_id}, key=row_id)
            elif result == 'recorded':
                emoji = "🟢" if evidence.closed_pnl >= 0 else "🔴"
                self.logger.info(f"{emoji} SIGNAL TRADE closed: {user_short} {position['symbol']} {side} "
                                 f"@ ${exit_price:.4f} ({exit_type}) P&L ${evidence.closed_pnl:+.2f}")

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
