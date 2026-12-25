"""
Nike Rocket Follower System - API Endpoints
============================================

FastAPI endpoints for managing followers, signals, and payments.

Endpoints:
- POST /api/broadcast-signal - Receive signals from master algo
- POST /api/broadcast-hold - Offer the BNB hold to followers (master)
- POST /api/users/register - New user signup
- GET /api/users/verify - Verify user access
- GET /api/users/stats - Get user statistics
- POST /api/setup-agent - Setup hosted trading agent (NEW!)
- GET /api/agent-status - Get agent status (NEW!)
- POST /api/stop-agent - Stop trading agent (NEW!)
- POST /api/start-agent - Start/resume trading agent (NEW!)
- POST /api/payments/create - Create payment link
- POST /api/payments/webhook - Coinbase Commerce webhook

Author: Nike Rocket Team
Updated: November 24, 2025
"""

from fastapi import APIRouter, HTTPException, Header, Depends, BackgroundTasks, Request
from fastapi.responses import JSONResponse, HTMLResponse
from sqlalchemy import and_, case, func, or_, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session
from datetime import datetime, timedelta, timezone
from typing import Optional, List, Dict
import os
import secrets
import asyncio
import hmac
import json
import logging
import re
import time
from pydantic import BaseModel, EmailStr
from hyperliquid.info import Info
from hyperliquid.utils import constants
from eth_account import Account

import close_guard
import config
import follower_guard
import hl_account
import hl_rate
import hold_guard
import signal_guard

from follower_models import (
    User, Signal, SignalDelivery, Trade, SystemStats,
    OpenPosition, MasterClose, HoldOffer, HoldSitout,
    get_db_session
)

# Import email service
from email_service import send_welcome_email, send_api_key_resend_email

# Initialize logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Initialize router
router = APIRouter()

# Environment variables
MASTER_API_KEY = os.getenv("MASTER_API_KEY")  # SEC-2: no default; broadcasts are refused (503) while unset

# Signal expiration settings
SIGNAL_EXPIRATION_MINUTES = 15  # Signals expire after 15 minutes

# T1 CLOSE (protocol 2): symbols a CLOSE may name, in the entry-broadcast format. The env list adds to these: a
# refused CLOSE (422) is final for the sender, so the symbols we hold can never be configured away.
CLOSE_SYMBOLS_ALWAYS = frozenset({'ADA/USDT', 'BNB/USDT'})
ENTRY_PROTOCOLS = (1, 2)

SQL_SIGNAL_V2_INSERT = (
    "INSERT INTO signals (signal_id, action, symbol, entry_price, stop_loss, take_profit, leverage, risk_pct, "
    "timeframe, trend_strength, volatility, notes, created_at, master_trade_id) VALUES (:signal_id, :action, "
    ":symbol, :entry_price, :stop_loss, :take_profit, :leverage, :risk_pct, :timeframe, :trend_strength, "
    ":volatility, :notes, :created_at, :master_trade_id) ON CONFLICT DO NOTHING RETURNING id")
SQL_MASTER_CLOSE_INSERT = (
    "INSERT INTO master_closes (master_trade_id, symbol, side, reason, master_closed_ms, received_at, matched) "
    "VALUES (:m, :symbol, :side, :reason, :closed_ms, :now, 0) ON CONFLICT DO NOTHING RETURNING master_trade_id")
# 19.4 step 5: matching is ONLY by master_trade_id through the row's signal, active rows only (never symbol/user/time)
SQL_CLOSE_JOBS_INSERT = (
    "INSERT INTO close_jobs (position_id, user_id, master_trade_id, status, attempts, created_at, updated_at) "
    "SELECT op.id, op.user_id, :m, 'pending', 0, :now, :now FROM open_positions op JOIN signals s "
    "ON op.signal_id = s.id WHERE s.master_trade_id = :m AND op.status IN ('open', 'needs_recovery') "
    "ON CONFLICT DO NOTHING RETURNING position_id, user_id")


# The customer's delivery endpoints are the ADA path only: a hold delivery is never shown, expired or reset there.
# NULL strategy = a signal from before the hold = ADA.
ADA_SIGNAL = func.coalesce(Signal.strategy, 't1') == 't1'


def close_known_symbols():
    raw = os.getenv('CLOSE_KNOWN_SYMBOLS') or ''
    return CLOSE_SYMBOLS_ALWAYS | frozenset(s.strip() for s in raw.split(',') if s.strip())


def _now_ms():
    return int(time.time() * 1000)


def _close_log():
    """The shared section-21 close event log (hosted_trading_loop owns it, so one file and one config sha)."""
    import hosted_trading_loop
    return hosted_trading_loop.close_event_log()


def _entry_v2_error(signal) -> Optional[str]:
    """Protocol-2 entry fields: protocol 1|2; master_trade_id, when present, 32 lowercase hex."""
    if signal.protocol not in ENTRY_PROTOCOLS:
        return 'protocol must be 1 or 2'
    if signal.master_trade_id is not None and not close_guard.is_master_trade_id(signal.master_trade_id):
        return 'master_trade_id must be 32 lowercase hex characters'
    return None


# ═══════════════════════════════════════════════════════════════════════════
# HYPERLIQUID WALLET VERIFICATION (Anti-Abuse)
# ═══════════════════════════════════════════════════════════════════════════

USE_TESTNET = os.getenv("USE_TESTNET", "false").lower() == "true"

HL_TIMEOUT_S = 10
SETUP_COOLDOWN_S = 60.0
SETUP_PER_MIN = 360                    # Hyperliquid weight a minute for all new setups; the same again for renewals
SETUP_WEIGHT = hl_rate.W_CTOR_UNCACHED + 2 * hl_account.W_USER_ROLE + hl_account.W_USER_ABSTRACTION

MSG_HL_UNREADABLE = "Could not check your key with Hyperliquid. Nothing was changed. Please try again in a minute."
MSG_TOO_FAST = "Please wait a minute, then try again. Nothing was changed."
MSG_BAD_KEY = "That private key is not valid. Copy the API wallet's private key from Hyperliquid and try again."
MSG_BAD_WALLET = "That wallet address is not valid. Paste your main wallet address: 0x followed by 40 characters."
MSG_NOT_AGENT = ("This private key is not an approved API wallet for that wallet address. In Hyperliquid, open "
                 "More > API, approve an API wallet for your main account, then enter its private key with your "
                 "main wallet address.")
MSG_NOT_MAIN = ("That address is a vault, sub-account or API wallet. Enter the address of your main Hyperliquid "
                "account.")
MSG_MODE = ("This Hyperliquid account mode is not supported yet. In Hyperliquid, switch your account to Standard "
            "mode, then try again.")
MSG_MODE_WARNING = ("Your key is saved, but new trades will not open until your Hyperliquid account is in "
                    "Standard mode.")
MSG_MODE_UNREAD = ("Your key is saved. We could not read your Hyperliquid account mode just now. New trades only "
                   "open while the account is in Standard mode.")
# the four used while unified accounts are accepted (hl_account.unified_enabled)
MSG_MODE_U = ("This Hyperliquid account mode is not supported. In Hyperliquid, switch your account to Unified or "
              "Standard mode, then try again.")
MSG_MODE_WARNING_U = ("Your key is saved, but new trades will not open until your Hyperliquid account is in Unified "
                      "or Standard mode.")
MSG_MODE_UNREAD_U = ("Your key is saved. We could not read your Hyperliquid account mode just now. New trades only "
                     "open while the account is in Unified or Standard mode.")
MSG_UNIFIED_NOTICE = ("Your account is in Unified mode, so we size trades from all the USDC in it, including USDC you "
                      "keep for spot trading. Other coins do not count. New trades do not open while your USDC also "
                      "backs another trade or order. Please leave enough USDC in the account while a trade is open.")
MSG_OPEN_TRADE = ("You have an open trade on your current wallet. Wait until it closes before changing wallets. "
                  "A new key for the same wallet can be saved now.")
MSG_ENTRY_RUNNING = "A trade is being placed on your account right now. Please try again in a minute."
MSG_NOT_SAVED = "Could not save your settings. Nothing was changed. Please try again."

MSG_RETIRED = "This endpoint is retired. Trading runs on our servers."
MSG_START_UNPAID = ("Your invoice is overdue, so new trades are paused. They can start again once it is paid. Use the "
                    "link in your invoice e-mail, or contact support.")
MSG_START_SUSPENDED = "Your account is suspended. Please contact support."
MSG_SETUP_UNPAID = "Your key is saved. New trades can start again once your overdue invoice is paid."
MSG_SETUP_SUSPENDED = "Your key is saved, but your account is suspended. Please contact support."
# The unpaid replies while new entries are closed for that follower: paying opens no trade
MSG_START_UNPAID_CLOSED = (f"Your invoice is overdue. {config.MSG_PAY_THEN_START} Use the link in your invoice e-mail, "
                           f"or contact support. {config.MSG_ENTRIES_CLOSED}")
MSG_SETUP_UNPAID_CLOSED = f"Your key is saved. {config.MSG_PAY_THEN_START} {config.MSG_ENTRIES_CLOSED}"
MSG_ACCOUNT_OWES = ("This wallet is already used by another Nike Rocket account with an unpaid bill, unbilled profit "
                    "or an open trade. Log in to that account, or contact support.")
MSG_PAY_BEFORE_WALLET = ("Please pay your open invoice before changing wallets. Renewing the key for the same wallet "
                         "still works. If you cannot pay it, contact support.")
MSG_ACCOUNT_SUSPENDED = "This wallet is linked to a suspended account. Please contact support."


def _read_setup_facts(wallet_address: str, derived_address: str, same_wallet: bool, source: str):
    """Blocking Hyperliquid reads for setup-agent (run in a thread): (may_trade, main address role, account mode)."""
    try:
        base_url = constants.TESTNET_API_URL if USE_TESTNET else constants.MAINNET_API_URL
        hl_rate.charge(hl_rate.W_CTOR_UNCACHED, source)
        info = Info(base_url, skip_ws=True, timeout=HL_TIMEOUT_S)
    except Exception as e:
        logger.warning(f"⚠️ Hyperliquid unreachable during setup: {type(e).__name__}")
        return None, None, None
    may_trade = hl_account.may_trade_for(info, wallet_address, derived_address, source)
    if may_trade is not True:
        return may_trade, None, None
    # A renewal of the stored wallet is not judged on the address again (ATTACK 4)
    role = None if same_wallet else hl_account.read_role(info, wallet_address, source)
    return True, role, hl_account.read_account_mode(info, wallet_address, source)


_setup_last = {}                       # user id -> monotonic time of the last Hyperliquid check
_setup_running = []                    # (user id, hl_rate source) of the Hyperliquid checks running now


def _setup_budget(user_id, source, urgent):
    """429 instead of Hyperliquid reads when one customer repeats setup, or when all setups of this kind together
    would pass their share of the shared budget (running ones count in full). New setups and renewals have separate
    shares. urgent (a renewal with an open trade) skips the share: that key must be able to close the trade."""
    now = time.monotonic()
    if any(u == user_id for u, _ in _setup_running) \
            or now - _setup_last.get(user_id, -SETUP_COOLDOWN_S) < SETUP_COOLDOWN_S:
        raise HTTPException(status_code=429, detail=MSG_TOO_FAST)
    if not urgent:
        total, _, by_source = hl_rate.window()
        reserved = (sum(1 for _, s in _setup_running if s == source) + 1) * SETUP_WEIGHT
        if by_source.get(source, 0) + reserved > SETUP_PER_MIN \
                or total + (len(_setup_running) + 1) * SETUP_WEIGHT > hl_rate.CEILING:
            raise HTTPException(status_code=429, detail=MSG_TOO_FAST)
    _setup_last[user_id] = now


def _has_active_row(db: Session, user_id: int) -> bool:
    return bool(db.execute(text("SELECT COUNT(*) FROM open_positions WHERE user_id = :u "
                                "AND status IN ('open', 'needs_recovery')"), {'u': user_id}).scalar())


async def verify_hl_credentials(private_key: str, wallet_address: str, same_wallet: bool,
                                user_id: int, urgent: bool) -> Optional[str]:
    """
    Prove that the key may trade for the wallet. Raises HTTPException (400 refused, 503 unreadable) with a message
    for the customer; returns None, the notice for an accepted unified account, or a warning for a renewal that is
    stored although new trades would be refused.

    Never puts an exception's text in a reply or a log line: it can carry the private key.
    """
    try:
        derived_address = Account.from_key(private_key).address
    except Exception:
        raise HTTPException(status_code=400, detail=MSG_BAD_KEY) from None
    if not re.fullmatch(r'0x[0-9a-fA-F]{40}', wallet_address):
        raise HTTPException(status_code=400, detail=MSG_BAD_WALLET)

    source = 'setup_renewal' if same_wallet else 'setup'
    _setup_budget(user_id, source, urgent)
    _setup_running.append((user_id, source))   # no await since the check above: two requests cannot both pass it
    try:
        may_trade, role, mode = await asyncio.to_thread(_read_setup_facts, wallet_address, derived_address,
                                                        same_wallet, source)
    finally:
        _setup_running.remove((user_id, source))
    if may_trade is None:
        raise HTTPException(status_code=503, detail=MSG_HL_UNREADABLE)
    if not may_trade:
        raise HTTPException(status_code=400, detail=MSG_NOT_AGENT)
    unified = hl_account.unified_enabled()
    notice = MSG_UNIFIED_NOTICE if mode == hl_account.UNIFIED else None
    if same_wallet:
        # ATTACK 4: the mode blocks new entries and new wallets, never the key that closes an open trade
        if mode is None:
            return MSG_MODE_UNREAD_U if unified else MSG_MODE_UNREAD
        if not hl_account.mode_accepted(mode):
            return MSG_MODE_WARNING_U if unified else MSG_MODE_WARNING
        return notice
    if role is None or mode is None:
        raise HTTPException(status_code=503, detail=MSG_HL_UNREADABLE)
    if role['role'] not in ('user', 'missing'):
        raise HTTPException(status_code=400, detail=MSG_NOT_MAIN)
    if not hl_account.mode_accepted(mode):
        raise HTTPException(status_code=400, detail=MSG_MODE_U if unified else MSG_MODE)
    return notice


async def check_wallet_abuse(wallet_address: str, current_user_id: int, db: Session) -> tuple[bool, Optional[str]]:
    """
    May this wallet move to this user? Every other account on it is asked: (blocked, message for the customer).
    The message and the log name no other customer.
    """
    existing_users = db.query(User).filter(
        func.lower(User.hl_wallet_address) == wallet_address.lower(),
        User.id != current_user_id
    ).all()

    for existing_user in existing_users:
        why = existing_user.blocks_new_account()
        if why == 'owes' or _has_active_row(db, existing_user.id):
            message = MSG_ACCOUNT_OWES
        elif why == 'suspended':
            message = MSG_ACCOUNT_SUSPENDED
        else:
            continue
        logger.warning(f"🚫 Wallet of user {existing_user.id} refused for user {current_user_id}")
        return (True, message)

    return (False, None)

class SignalBroadcast(BaseModel):
    """Signal from master algorithm"""
    action: str  # BUY or SELL
    symbol: str  # ADA/USDT
    entry_price: float
    stop_loss: float
    take_profit: float
    leverage: float
    risk_pct: float  # Required risk fraction; signal_guard bounds it to (0, MAX_BROADCAST_RISK_PCT=0.03]
    timeframe: Optional[str] = None
    trend_strength: Optional[float] = None
    volatility: Optional[float] = None
    notes: Optional[str] = None
    master_trade_id: Optional[str] = None  # T1 CLOSE protocol 2: the master's trade id (32 lowercase hex)
    protocol: int = 1                      # 1 = legacy entry, 2 = carries master_trade_id


class CloseBroadcast(BaseModel):
    """T1 CLOSE (protocol 2, spec 19.3) from the master: close every follower position opened from that entry.
    Built only after close_guard.validate_close_payload accepted the raw JSON (strict types, 422 otherwise)."""
    protocol: int
    action: str
    master_trade_id: str
    symbol: str
    side: str           # side of the ENTRY being closed: BUY | SELL
    reason: str         # 'time_exit'
    master_closed_ms: int


class UserRegistration(BaseModel):
    """New user signup"""
    email: EmailStr
    wallet_address: Optional[str] = None


class PaymentCreate(BaseModel):
    """Create payment charge"""
    amount: float
    for_month: str  # "2025-11"


class ExecutionConfirmation(BaseModel):
    """Confirm signal execution"""
    delivery_id: int


class ExecutionConfirmRequest(BaseModel):
    """Confirm signal execution with details (BUG #5 FIX)"""
    delivery_id: int
    signal_id: Optional[str] = None
    executed_at: Optional[str] = None
    execution_price: Optional[float] = None


class RetryFailedSignalRequest(BaseModel):
    """Request to retry a failed signal (ISSUE #2)"""
    failed_signal_id: int


class SetupAgentRequest(BaseModel):
    """Request to setup trading agent with Hyperliquid credentials"""
    hl_private_key: str
    hl_wallet_address: str


# ==================== DEPENDENCY INJECTION ====================

def get_db():
    """Database session dependency"""
    from sqlalchemy import create_engine
    DATABASE_URL = os.getenv("DATABASE_URL")
    if not DATABASE_URL:
        raise Exception("DATABASE_URL not set")
    
    # Handle Railway postgres:// to postgresql://
    if DATABASE_URL.startswith("postgres://"):
        DATABASE_URL = DATABASE_URL.replace("postgres://", "postgresql://", 1)
    
    engine = create_engine(DATABASE_URL)
    session = get_db_session(engine)
    try:
        yield session
    finally:
        session.close()


def verify_master_key(x_master_key: str = Header(None)):
    """Verify master API key from broadcasting algo (SEC-2: no default key; constant-time compare)"""
    if not MASTER_API_KEY:
        raise HTTPException(status_code=503, detail="Broadcast disabled: MASTER_API_KEY not configured")
    if not (x_master_key and hmac.compare_digest(x_master_key.encode(), MASTER_API_KEY.encode())):
        raise HTTPException(status_code=401, detail="Invalid master API key")
    return True


def verify_user_key(x_api_key: str = Header(None), db: Session = Depends(get_db)):
    """Verify user API key and return user"""
    if not x_api_key:
        raise HTTPException(status_code=401, detail="API key required")
    
    user = db.query(User).filter(User.api_key == x_api_key).first()
    if not user:
        raise HTTPException(status_code=404, detail="Invalid API key")
    
    return user


# ==================== SIGNAL ENDPOINTS ====================

@router.post("/api/broadcast-signal")
async def broadcast_signal(
    signal: SignalBroadcast,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
    _: bool = Depends(verify_master_key)
):
    """
    Receive signal from master algorithm
    
    Called by: Your algo when it opens a position
    Auth: Requires MASTER_API_KEY
    """
    # Wave 1 (C46 / I11): validate BEFORE the try below (its except would turn a 422 into a 500) and before any DB write
    err = signal_guard.validate_signal_payload(signal.action, signal.entry_price, signal.stop_loss,
                                               signal.take_profit, signal.leverage, signal.risk_pct)
    if err:
        raise HTTPException(status_code=422, detail=err)
    v2_err = _entry_v2_error(signal)   # T1 CLOSE protocol 2 fields, also before any DB write
    if v2_err:
        raise HTTPException(status_code=422, detail=v2_err)
    try:
        # Generate signal ID
        signal_id = secrets.token_urlsafe(16)

        if signal.master_trade_id is not None:
            # Protocol 2: idempotent on master_trade_id (partial unique index); a repeat makes no signal and
            # no deliveries
            signal_pk = db.execute(text(SQL_SIGNAL_V2_INSERT), {
                'signal_id': signal_id, 'action': signal.action, 'symbol': signal.symbol,
                'entry_price': signal.entry_price, 'stop_loss': signal.stop_loss,
                'take_profit': signal.take_profit, 'leverage': signal.leverage, 'risk_pct': signal.risk_pct,
                'timeframe': signal.timeframe, 'trend_strength': signal.trend_strength,
                'volatility': signal.volatility, 'notes': signal.notes, 'created_at': datetime.utcnow(),
                'master_trade_id': signal.master_trade_id}).scalar()
            if signal_pk is None:
                first_id = db.execute(text("SELECT signal_id FROM signals WHERE master_trade_id = :m"),
                                      {'m': signal.master_trade_id}).scalar()
                db.commit()
                logger.info(f"📡 Duplicate v2 entry {signal.master_trade_id}: no new signal, no deliveries")
                return {
                    "status": "success",
                    "duplicate": True,
                    "signal_id": first_id,
                    "master_trade_id": signal.master_trade_id,
                    "delivered_to": 0,
                    "expires_in_minutes": SIGNAL_EXPIRATION_MINUTES,
                    "timestamp": datetime.utcnow().isoformat()
                }
            signal_ref = {'signal_id': signal_pk}
        else:
            # Store signal in database
            db_signal = Signal(
                signal_id=signal_id,
                action=signal.action,
                symbol=signal.symbol,
                entry_price=signal.entry_price,
                stop_loss=signal.stop_loss,
                take_profit=signal.take_profit,
                leverage=signal.leverage,
                risk_pct=signal.risk_pct,
                timeframe=signal.timeframe,
                trend_strength=signal.trend_strength,
                volatility=signal.volatility,
                notes=signal.notes
            )
            db.add(db_signal)
            signal_ref = {'signal': db_signal}

        # Get all active users
        active_users = db.query(User).filter(
            User.access_granted == True
        ).all()

        # Create delivery records
        for user in active_users:
            db.add(SignalDelivery(user_id=user.id, **signal_ref))

        # One commit for the signal and its deliveries: a crash before it leaves nothing, so the retry is not
        # answered "duplicate" for a signal that nobody received
        db.commit()
        
        logger.info(f"📡 Signal broadcast: {signal.action} on {signal.symbol}")
        logger.info(f"   Delivered to {len(active_users)} active followers")
        logger.info(f"   ⏰ Expires in {SIGNAL_EXPIRATION_MINUTES} minutes")
        
        return {
            "status": "success",
            "signal_id": signal_id,
            "delivered_to": len(active_users),
            "expires_in_minutes": SIGNAL_EXPIRATION_MINUTES,
            "timestamp": datetime.utcnow().isoformat()
        }
    
    except Exception as e:
        db.rollback()
        logger.error(f"❌ Error broadcasting signal: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/api/broadcast-close")
async def broadcast_close(
    request: Request,
    db: Session = Depends(get_db),
    _: bool = Depends(verify_master_key)
):
    """
    T1 CLOSE (protocol 2, spec 19.3/19.6): the master's 168 h time exit. Records the close once (master_closes,
    idempotent on master_trade_id) and one close_jobs row per matched position, in one transaction; the trading
    loop's process_close_jobs() executes them. No SignalDelivery and no 15-minute expiry.

    Auth: MASTER_API_KEY (503 unset, 401 wrong). Payload: close_guard.validate_close_payload -> 422 before any
    DB write. 200 {"accepted": true, "duplicate": false|true, "followers_matched": n} (a repeat answers the
    first receipt's n).
    """
    log = _close_log()
    try:
        body = await request.json()
    except Exception:
        body = None
    err = close_guard.validate_close_payload(body, close_known_symbols(), _now_ms())
    if err:
        mid = body.get('master_trade_id') if isinstance(body, dict) else None
        log.emit(close_guard.EV_PAYLOAD_REJECTED, master_trade_id=mid if close_guard.is_master_trade_id(mid) else None,
                 reason=err)
        raise HTTPException(status_code=422, detail=err)
    close = CloseBroadcast(**{k: body[k] for k in CloseBroadcast.model_fields})
    now = datetime.utcnow()
    try:
        inserted = db.execute(text(SQL_MASTER_CLOSE_INSERT), {
            'm': close.master_trade_id, 'symbol': close.symbol, 'side': close.side, 'reason': close.reason,
            'closed_ms': close.master_closed_ms, 'now': now}).scalar()
        if inserted is None:
            n_first = db.execute(text("SELECT matched FROM master_closes WHERE master_trade_id = :m"),
                                 {'m': close.master_trade_id}).scalar()
            db.commit()
            log.emit(close_guard.EV_DUPLICATE, master_trade_id=close.master_trade_id,
                     followers_matched=int(n_first or 0))
            return {"accepted": True, "duplicate": True, "followers_matched": int(n_first or 0)}
        jobs = [dict(r._mapping) for r in db.execute(text(SQL_CLOSE_JOBS_INSERT),
                                                     {'m': close.master_trade_id, 'now': now}).fetchall()]
        db.execute(text("UPDATE master_closes SET matched = :n WHERE master_trade_id = :m"),
                   {'n': len(jobs), 'm': close.master_trade_id})
        db.commit()
    except Exception as e:
        db.rollback()
        logger.error(f"❌ Error recording CLOSE {close.master_trade_id}: {e}")
        log.emit('CLOSE_RECEIVE_ERROR', severity='error', master_trade_id=close.master_trade_id, error=repr(e)[:300])
        raise HTTPException(status_code=500, detail="close not recorded")

    log.emit(close_guard.EV_RECEIVED, master_trade_id=close.master_trade_id, symbol=close.symbol, side=close.side,
             reason=close.reason, master_closed_ms=close.master_closed_ms, followers_matched=len(jobs),
             matched_rows=jobs)
    for job in jobs:
        log.emit(close_guard.EV_JOB_CREATED, master_trade_id=close.master_trade_id, **job)
    if not jobs:
        log.emit(close_guard.EV_NO_MATCH, master_trade_id=close.master_trade_id, symbol=close.symbol)
    logger.info(f"📡 CLOSE {close.master_trade_id} ({close.reason}) on {close.symbol}: {len(jobs)} position(s) matched")
    return {"accepted": True, "duplicate": False, "followers_matched": len(jobs)}


# ==================== BNB HOLD OFFER (wave 3) ====================

def _hold_eligible_users(db: Session, signal_db_id: int, mtid: str, leader_trade_id: str):
    """Followers to deliver an offer to: access, agent on, credentials, hold_enabled not false, on
    HOLD_USER_ALLOWLIST (blank = nobody). Left out: any row of this trade or of the same leader trade, in any status,
    unless it proves nothing was entered; a sit-out; a delivery of this signal still waiting (< 15 min old).
    A read error propagates: it must never become an empty list."""
    users = db.query(User).filter(
        User.access_granted == True, User.agent_active == True, User.credentials_set == True,
        or_(User.hold_enabled.is_(None), User.hold_enabled == True)).all()
    same_trade = Signal.master_trade_id == mtid
    if leader_trade_id:
        same_trade = or_(same_trade, Signal.hold_leader_trade_id == leader_trade_id)
    never_entered = and_(func.coalesce(OpenPosition.status, '') == 'closed_manual',
                         OpenPosition.entry_order_id == 'not-entered')
    blocked = {r[0] for r in db.query(OpenPosition.user_id).join(Signal, OpenPosition.signal_id == Signal.id)
               .filter(same_trade, ~never_entered).all()}
    blocked |= {r[0] for r in db.query(HoldSitout.user_id).filter(HoldSitout.master_trade_id == mtid).all()}
    blocked |= {r[0] for r in db.query(SignalDelivery.user_id).filter(
        SignalDelivery.signal_id == signal_db_id,
        func.coalesce(SignalDelivery.acknowledged, False) == False,
        func.coalesce(SignalDelivery.failed, False) == False,
        SignalDelivery.delivered_at > datetime.utcnow() - timedelta(minutes=SIGNAL_EXPIRATION_MINUTES)).all()}
    allow = hold_guard.parse_allowlist(os.getenv('HOLD_USER_ALLOWLIST'))
    return [u for u in users if u.id not in blocked and hold_guard.user_allowed(allow, u.id, u.email)]


class _SecondHoldId(Exception):
    """A new master_trade_id for a leader trade that already has a hold signal."""

    def __init__(self, existing):
        super().__init__(existing)
        self.existing = existing


def _record_hold(db: Session, p: dict) -> dict:
    """Check and write one offer in one commit; returns the reply.

    Plain def, called on the event loop on purpose: with no await between the checks and the commit, a second POST in
    this process cannot slip in between them (the leader-trade check has no unique index behind it). Across processes
    the signals and hold_offers keys reject a repeat of the same offer."""
    mtid, offer_ms, leader = p['master_trade_id'], p['offer_ms'], p['leader_trade_id']
    ref, stop = float(p['ref_entry']), float(p['stop_loss'])
    r_b, n2 = float(p['r_b']), float(p['n2'])
    if db.query(HoldOffer).filter(HoldOffer.master_trade_id == mtid, HoldOffer.offer_ms == offer_ms).first():
        return {"accepted": True, "duplicate": True, "delivered_to": 0}
    if db.query(MasterClose).filter(MasterClose.master_trade_id == mtid).first():
        logger.warning(f"🚫 HOLD {mtid}: the master already closed this trade - not offered")
        return {"accepted": True, "skipped": "HOLD_ALREADY_CLOSED", "duplicate": False, "delivered_to": 0}
    sig = db.query(Signal).filter(Signal.master_trade_id == mtid).first()
    if sig is not None:
        if (sig.strategy or 't1') != 'hold' or sig.symbol != p['symbol']:
            raise HTTPException(status_code=422, detail="master_trade_id belongs to a non-hold signal")
        same = (abs((sig.entry_price or 0) - ref) <= 1e-9 * ref and abs((sig.stop_loss or 0) - stop) <= 1e-9 * ref
                and abs((sig.hold_r_b or 0) - r_b) <= 1e-9 and abs((sig.hold_n2 or 0) - n2) <= 1e-9)
        if not same:
            raise HTTPException(status_code=422, detail="hold parameters differ from the first offer")
    else:
        twin = db.query(Signal).filter(Signal.strategy == 'hold', Signal.hold_leader_trade_id == leader).first()
        if twin is not None:
            raise _SecondHoldId(twin.master_trade_id)
        sig = Signal(signal_id=secrets.token_urlsafe(16), action='BUY', symbol=p['symbol'], entry_price=ref,
                     stop_loss=stop, take_profit=None, leverage=float(hold_guard.HOLD_LEVERAGE), risk_pct=r_b,
                     strategy='hold', hold_r_b=r_b, hold_n2=n2, hold_leader_trade_id=leader,
                     hold_leader_entry_ms=p['leader_entry_ms'], master_trade_id=mtid,
                     notes='BNB hold copied from Binance')
        db.add(sig)
        db.flush()
    signal_id = sig.signal_id
    # the STORED leader trade: it is the one the delivery carries into the entry
    users = _hold_eligible_users(db, sig.id, mtid, sig.hold_leader_trade_id)
    for u in users:
        db.add(SignalDelivery(signal_id=sig.id, user_id=u.id, offer_ms=offer_ms))
    db.add(HoldOffer(master_trade_id=mtid, offer_ms=offer_ms, offer_kind=p['offer_kind'], delivered=len(users)))
    delivered_to = len(users)
    db.commit()
    logger.info(f"📡 HOLD offer {p['offer_kind']} {mtid} offer_ms={offer_ms}: {delivered_to} follower(s)")
    return {"accepted": True, "duplicate": False, "delivered_to": delivered_to, "signal_id": signal_id}


async def _second_hold_id_alarm(db: Session, msg: str, new_mtid: str, old_mtid: str):
    """error_logs row + admin e-mail. Never raises: the refusal stands without them."""
    try:
        db.execute(text("INSERT INTO error_logs (api_key, error_type, error_message, context) "
                        "VALUES (:k, :t, :m, :c)"),
                   {'k': 'system', 't': 'HOLD_DUPLICATE_LEADER_TRADE', 'm': msg[:500],
                    'c': json.dumps({'new_master_trade_id': new_mtid, 'existing_master_trade_id': old_mtid})})
        db.commit()
    except Exception as e:
        db.rollback()
        logger.error(f"⚠️ HOLD_DUPLICATE_LEADER_TRADE error_logs row not written: {type(e).__name__}")
    try:
        from order_utils import notify_admin
        await notify_admin(title="HOLD_DUPLICATE_LEADER_TRADE (Hyperliquid follower)",
                           details={"New master_trade_id": new_mtid, "Existing": old_mtid,
                                    "Action": "offer refused (409); check the master's state"}, level="error")
    except Exception as e:
        logger.error(f"⚠️ HOLD_DUPLICATE_LEADER_TRADE admin alert failed: {type(e).__name__}")


@router.post("/api/broadcast-hold")
async def broadcast_hold(
    request: Request,
    db: Session = Depends(get_db),
    _: bool = Depends(verify_master_key)
):
    """
    Offer the Binance BNB hold to followers (protocol hold-1). Auth: MASTER_API_KEY.

    Idempotent per (master_trade_id, offer_ms). The first offer of a trade creates its strategy='hold' signal; a
    re-offer reuses it. The relay counts any 2xx as sent and sends anything else again later, so 200 "duplicate" is
    answered only for an offer that is stored.
    """
    try:
        body = await request.json()
    except Exception:
        body = None
    err = hold_guard.validate_hold_payload(body, close_known_symbols(), _now_ms())
    if err:
        logger.warning(f"🚫 HOLD rejected (422): {err}")
        raise HTTPException(status_code=422, detail=err)
    if not config.hold_switch()['effective']:
        logger.info("⏭️ HOLD offer ignored: the hold is off")
        return {"accepted": True, "skipped": "HOLD_DISABLED", "duplicate": False, "delivered_to": 0}
    mtid, offer_ms = body['master_trade_id'], body['offer_ms']
    try:
        return _record_hold(db, body)
    except HTTPException:
        db.rollback()
        raise
    except _SecondHoldId as e:
        db.rollback()
        msg = (f"hold offer with a new master_trade_id {mtid} for leader_trade_id {body['leader_trade_id']} "
               f"already offered as {e.existing}")
        logger.error(f"🚨 HOLD_DUPLICATE_LEADER_TRADE: {msg}")
        await _second_hold_id_alarm(db, msg, mtid, e.existing)
        raise HTTPException(status_code=409, detail="HOLD_DUPLICATE_LEADER_TRADE: " + msg)
    except IntegrityError as e:
        db.rollback()
        try:
            stored = db.query(HoldOffer).filter(HoldOffer.master_trade_id == mtid,
                                                HoldOffer.offer_ms == offer_ms).first() is not None
        except Exception:
            stored = False
        if stored:
            return {"accepted": True, "duplicate": True, "delivered_to": 0}
        logger.error(f"❌ HOLD {mtid} not recorded: {type(e).__name__}")
        raise HTTPException(status_code=500, detail="hold not recorded")
    except Exception as e:
        db.rollback()
        logger.error(f"❌ HOLD {mtid} not recorded: {close_guard.redact_text(str(e))[:200]}")
        raise HTTPException(status_code=500, detail="hold not recorded")


@router.get("/api/latest-signal")
async def get_latest_signal():
    raise HTTPException(status_code=410, detail=MSG_RETIRED)


@router.post("/api/acknowledge-signal")
async def acknowledge_signal(
    data: ExecutionConfirmation,
    user: User = Depends(verify_user_key),
    db: Session = Depends(get_db)
):
    """
    Acknowledge signal receipt/execution
    
    Called by: Follower agent after executing signal
    Auth: Requires user API key
    """
    try:
        # Find delivery
        delivery = db.query(SignalDelivery).filter(
            SignalDelivery.id == data.delivery_id,
            SignalDelivery.user_id == user.id
        ).first()
        
        if not delivery:
            raise HTTPException(status_code=404, detail="Delivery not found")
        
        # Mark as acknowledged
        delivery.acknowledged = True
        if delivery.acknowledged_at is None:    # the monitor may date the trade by it: the first stamp stays
            delivery.acknowledged_at = datetime.utcnow()
        
        db.commit()
        
        logger.info(f"✓ Signal acknowledged by {user.email}")
        
        return {
            "status": "success",
            "message": "Signal acknowledged"
        }
    
    except Exception as e:
        logger.error(f"❌ Error acknowledging signal: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# ==================== BUG #5 FIX: Missing /api/confirm-execution endpoint ====================

@router.post("/api/confirm-execution")
async def confirm_execution(
    data: ExecutionConfirmRequest,
    x_api_key: str = Header(None, alias="X-API-Key"),
    db: Session = Depends(get_db)
):
    """
    Confirm successful signal execution (two-phase acknowledgment)
    
    BUG #5 FIX: This endpoint was missing, causing 404 errors and potential duplicate trades.
    
    Called by: Follower agent after successfully executing trade
    Auth: Requires user API key in header
    
    Purpose:
    - Marks signal as executed (prevents re-delivery)
    - Records execution timestamp and price
    - Idempotent - safe to call multiple times
    """
    try:
        # Verify API key
        if not x_api_key:
            raise HTTPException(status_code=401, detail="API key required in X-API-Key header")
        
        user = db.query(User).filter(User.api_key == x_api_key).first()
        if not user:
            raise HTTPException(status_code=404, detail="Invalid API key")
        
        # Find delivery
        delivery = db.query(SignalDelivery).filter(
            SignalDelivery.id == data.delivery_id,
            SignalDelivery.user_id == user.id
        ).first()
        
        if not delivery:
            raise HTTPException(status_code=404, detail="Delivery not found")
        
        # Check if already confirmed (idempotent)
        if getattr(delivery, 'executed', False):
            logger.info(f"✓ Signal {data.delivery_id} already confirmed for {user.email}")
            return {
                "status": "already_confirmed",
                "message": "Signal was already confirmed",
                "delivery_id": data.delivery_id
            }
        
        # Parse execution timestamp
        executed_at = datetime.utcnow()
        if data.executed_at:
            try:
                executed_at = datetime.fromisoformat(data.executed_at.replace('Z', '+00:00'))
            except:
                pass  # Use default
        
        # Mark as acknowledged AND executed
        delivery.acknowledged = True
        # the server's own stamp, never the customer's: the guardian leaves a just-acknowledged user alone, and a
        # date far ahead would switch it off for this account. The customer's value goes to executed_at only
        if delivery.acknowledged_at is None:
            delivery.acknowledged_at = datetime.utcnow()
        
        # Set executed if column exists
        if hasattr(delivery, 'executed'):
            delivery.executed = True
        if hasattr(delivery, 'executed_at'):
            delivery.executed_at = executed_at
        if hasattr(delivery, 'execution_price') and data.execution_price:
            delivery.execution_price = data.execution_price
        
        db.commit()
        
        logger.info(f"✅ Signal execution confirmed:")
        logger.info(f"   User: {user.email}")
        logger.info(f"   Delivery ID: {data.delivery_id}")
        logger.info(f"   Signal ID: {data.signal_id}")
        
        return {
            "status": "confirmed",
            "message": "Signal execution confirmed",
            "delivery_id": data.delivery_id,
            "executed_at": executed_at.isoformat()
        }
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"❌ Error confirming execution: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# ==================== ISSUE #2 FIX: Failed Signals Retry Queue ====================

@router.post("/api/mark-signal-failed")
async def mark_signal_failed():
    raise HTTPException(status_code=410, detail=MSG_RETIRED)


@router.get("/api/failed-signals")
async def get_failed_signals(
    x_api_key: str = Header(None, alias="X-API-Key"),
    limit: int = 50,
    db: Session = Depends(get_db)
):
    """
    Get list of failed signals for a user (ISSUE #2)
    
    Called by: Dashboard or admin panel
    Purpose: Review and retry failed trades
    """
    try:
        if not x_api_key:
            raise HTTPException(status_code=401, detail="API key required")
        
        user = db.query(User).filter(User.api_key == x_api_key).first()
        if not user:
            raise HTTPException(status_code=404, detail="Invalid API key")
        
        failed_deliveries = db.query(SignalDelivery).join(Signal).filter(
            SignalDelivery.user_id == user.id,
            SignalDelivery.failed == True,
            ADA_SIGNAL
        ).order_by(Signal.created_at.desc()).limit(limit).all()
        
        signals = []
        for delivery in failed_deliveries:
            signals.append({
                "delivery_id": delivery.id,
                "signal_id": delivery.signal.signal_id,
                "action": delivery.signal.action,
                "symbol": delivery.signal.symbol,
                "entry_price": delivery.signal.entry_price,
                "failure_reason": getattr(delivery, 'failure_reason', None),
                "retry_count": getattr(delivery, 'retry_count', 0),
                "created_at": delivery.signal.created_at.isoformat()
            })
        
        return {
            "status": "success",
            "failed_signals": signals,
            "count": len(signals)
        }
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"❌ Error getting failed signals: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/api/retry-failed-signal")
async def retry_failed_signal(
    data: RetryFailedSignalRequest,
    x_api_key: str = Header(None, alias="X-API-Key"),
    db: Session = Depends(get_db)
):
    """
    Reset a failed signal for retry (ISSUE #2)
    
    Called by: Admin or user dashboard
    Purpose: Allow retry of failed trades
    """
    try:
        if not x_api_key:
            raise HTTPException(status_code=401, detail="API key required")
        
        user = db.query(User).filter(User.api_key == x_api_key).first()
        if not user:
            raise HTTPException(status_code=404, detail="Invalid API key")
        
        delivery = db.query(SignalDelivery).join(Signal).filter(
            SignalDelivery.id == data.failed_signal_id,
            SignalDelivery.user_id == user.id,
            SignalDelivery.failed == True,
            ADA_SIGNAL
        ).first()
        
        if not delivery:
            raise HTTPException(status_code=404, detail="Failed signal not found")
        
        # Reset for retry
        delivery.failed = False
        delivery.failure_reason = None
        delivery.acknowledged = False
        if hasattr(delivery, 'executed'):
            delivery.executed = False
        
        db.commit()
        
        logger.info(f"🔄 Signal reset for retry:")
        logger.info(f"   User: {user.email}")
        logger.info(f"   Delivery ID: {data.failed_signal_id}")
        
        return {
            "status": "reset_for_retry",
            "delivery_id": data.failed_signal_id,
            "message": "Signal will be delivered on next poll"
        }
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"❌ Error retrying signal: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# ==================== TRADE REPORTING ====================

@router.post("/api/report-pnl")
async def report_pnl():
    raise HTTPException(status_code=410, detail=MSG_RETIRED)


# ==================== USER MANAGEMENT ====================

@router.post("/api/users/register")
async def register_user(
    data: UserRegistration,
    db: Session = Depends(get_db)
):
    """
    Register new user (EMAIL-ONLY FLOW for security)
    
    Called by: Signup form
    Public: No auth required
    
    Flow:
    - New user: Create account, send welcome email with API key
    - Existing user: Resend API key via email
    - NEVER returns API key in response (email only!)
    """
    try:
        # Check if email already exists
        existing = db.query(User).filter(User.email == data.email).first()
        
        if existing:
            # EXISTING USER - Resend API key via email
            logger.info(f"🔄 Existing user requesting API key: {data.email}")
            
            # Send API key via email
            email_sent = send_api_key_resend_email(existing.email, existing.api_key)
            
            if email_sent:
                return {
                    "status": "success",
                    "message": "API key sent to your email",
                    "email": existing.email
                }
            else:
                # Email failed but don't expose this to user
                logger.error(f"❌ Failed to send email to {existing.email}")
                return {
                    "status": "success",
                    "message": "API key sent to your email",
                    "email": existing.email
                }
        
        # NEW USER - Create account
        api_key = f"nk_{secrets.token_urlsafe(32)}"
        
        user = User(
            email=data.email,
            api_key=api_key,
            hl_wallet_address=data.wallet_address if data.wallet_address else None,
            access_granted=True  # Grant access immediately (30-day billing starts on first trade)
        )
        
        db.add(user)
        db.commit()
        db.refresh(user)
        
        logger.info(f"✅ New user registered: {data.email}")
        
        # Send welcome email with API key
        email_sent = send_welcome_email(user.email, user.api_key)
        
        if not email_sent:
            logger.error(f"⚠️ Email failed for {user.email}, but user created")
        
        # SECURITY: Never return API key in response!
        return {
            "status": "success",
            "message": "Account created! Check your email for API key.",
            "email": user.email
        }
    
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"❌ Error registering user: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/api/users/verify")
async def verify_user(
    user: User = Depends(verify_user_key),
    db: Session = Depends(get_db)
):
    """
    Verify user access status
    
    Called by: Follower agent on startup
    Auth: Requires user API key
    """
    # Reads only: an overdue invoice already stops new trades, and nothing here may overwrite a suspension reason
    payment_ok = user.check_payment_status()
    access_granted = bool(user.access_granted and payment_ok)
    reason = user.suspension_reason if payment_ok else (user.suspension_reason or "Monthly fee overdue")
    
    return {
        "access_granted": access_granted,
        "email": user.email,
        # 30-day billing fields
        "current_cycle_profit": user.current_cycle_profit or 0,
        "current_cycle_trades": user.current_cycle_trades or 0,
        "pending_invoice_amount": user.pending_invoice_amount or 0,
        "invoice_due_date": user.invoice_due_date.isoformat() if user.invoice_due_date else None,
        "suspension_reason": None if access_granted else reason
    }


@router.get("/api/users/stats")
async def get_user_stats(
    user: User = Depends(verify_user_key),
    db: Session = Depends(get_db)
):
    """
    Get user statistics
    
    Called by: User dashboard or follower agent
    Auth: Requires user API key
    """
    # Get recent trades
    recent_trades = db.query(Trade).filter(
        Trade.user_id == user.id
    ).order_by(Trade.closed_at.desc()).limit(10).all()
    
    return {
        "email": user.email,
        "access_granted": user.access_granted,
        
        # 30-day billing cycle stats
        "billing_cycle_start": user.billing_cycle_start.isoformat() if user.billing_cycle_start else None,
        "current_cycle_profit": user.current_cycle_profit or 0,
        "current_cycle_trades": user.current_cycle_trades or 0,
        "pending_invoice_amount": user.pending_invoice_amount or 0,
        "invoice_due_date": user.invoice_due_date.isoformat() if user.invoice_due_date else None,
        
        # All-time stats
        "total_profit": user.total_profit,
        "total_trades": user.total_trades,
        "total_fees_paid": user.total_fees_paid,
        
        # Recent trades
        "recent_trades": [
            {
                "trade_id": trade.trade_id,
                "symbol": trade.symbol,
                "profit": trade.profit_usd,
                "closed_at": trade.closed_at.isoformat()
            }
            for trade in recent_trades
        ]
    }


# ==================== HOSTED AGENT SETUP (NEW!) ====================

@router.post("/api/setup-agent")
async def setup_agent(
    data: SetupAgentRequest,
    x_api_key: str = Header(..., alias="X-API-Key"),
    db: Session = Depends(get_db)
):
    """
    Setup customer's trading agent with Hyperliquid credentials
    
    Called by: /setup page after customer enters credentials
    Auth: Requires user API key
    
    This endpoint:
    1. Validates Hyperliquid credentials
    2. Fetches and stores Hyperliquid account UID (anti-abuse measure)
    3. Checks if this Hyperliquid account has unpaid invoices from previous accounts
    4. Encrypts and stores Hyperliquid credentials
    5. Marks user as ready for agent activation
    6. Multi-agent manager will pick them up automatically
    
    ANTI-ABUSE: Users cannot create new accounts to avoid paying invoices.
    The Hyperliquid account UID is tied to their KYC-verified identity.
    """
    
    # Find user
    user = db.query(User).filter(User.api_key == x_api_key).first()
    if not user:
        raise HTTPException(status_code=401, detail="Invalid API key")
    
    # Validate Hyperliquid credentials format
    if not data.hl_private_key or not data.hl_wallet_address:
        raise HTTPException(status_code=400, detail="Both private key and wallet address required")
    
    if len(data.hl_private_key) < 10:
        raise HTTPException(status_code=400, detail="Invalid private key format")
    
    if len(data.hl_wallet_address) < 20:
        raise HTTPException(status_code=400, detail="Invalid wallet address format")
    
    try:
        # ═══════════════════════════════════════════════════════════════
        # STEP 1: Prove the key may trade for this wallet
        # ═══════════════════════════════════════════════════════════════
        logger.info(f"🔐 Validating HL credentials for: {user.email}")

        wallet = data.hl_wallet_address
        # A renewal needs a key that was proven before: sign-up stores a typed, unproven wallet address
        same_wallet = bool(user.credentials_set and user.hl_private_key_encrypted and user.hl_wallet_address
                           and user.hl_wallet_address.lower() == wallet.lower())
        # The monitor reads the stored wallet: changing it under an open trade would make the trade look closed
        if not same_wallet and _has_active_row(db, user.id):
            raise HTTPException(status_code=409, detail=MSG_OPEN_TRADE)
        # A new wallet does not leave an overdue bill behind; the same wallet's key is always renewed
        if not same_wallet and not user.check_payment_status():
            raise HTTPException(status_code=403, detail=MSG_PAY_BEFORE_WALLET)

        warning = await verify_hl_credentials(data.hl_private_key, wallet, same_wallet, user.id,
                                              urgent=same_wallet and _has_active_row(db, user.id))
        logger.info(f"✅ HL credentials proven. Wallet: {wallet[:20]}...")
        if warning and warning != MSG_UNIFIED_NOTICE:
            logger.warning(f"⚠️ Key renewed for {user.email} on an account mode that blocks new trades")

        # ═══════════════════════════════════════════════════════════════
        # STEP 2: Check for abuse (unpaid invoices from previous accounts)
        # A renewal of the stored wallet passed this already and is always stored
        # ═══════════════════════════════════════════════════════════════
        if not same_wallet:
            is_blocked, block_reason = await check_wallet_abuse(wallet, user.id, db)
            if is_blocked:
                logger.warning(f"🚫 Setup blocked for {user.email}: {block_reason}")
                raise HTTPException(status_code=403, detail=block_reason)
            # Again, after the awaits above: a trade may have opened meanwhile, or be on its way (no row yet). No
            # await from here to the commit
            if follower_guard.is_inflight(user.id):
                raise HTTPException(status_code=409, detail=MSG_ENTRY_RUNNING)
            if _has_active_row(db, user.id):
                raise HTTPException(status_code=409, detail=MSG_OPEN_TRADE)

        # ═══════════════════════════════════════════════════════════════
        # STEP 3: Store credentials and Hyperliquid account UID
        # ═══════════════════════════════════════════════════════════════
        
        # Read again after the Hyperliquid check above: an admin suspension or an invoice set meanwhile must count
        db.refresh(user)
        if not same_wallet and not user.check_payment_status():
            raise HTTPException(status_code=403, detail=MSG_PAY_BEFORE_WALLET)

        # Encrypt and store credentials
        user.set_hl_credentials(data.hl_private_key, wallet)

        # Mark as ready
        user.credentials_set = True
        
        # Set API wallet expiry (180 days from now - Hyperliquid max)
        user.api_wallet_expires_at = datetime.utcnow() + timedelta(days=180)
        user.api_expiry_last_reminder_days = None  # Reset reminders
        
        # The key is always stored (it may have an open trade to close). Only a billing suspension is lifted here
        blocked = user.refresh_access()
        
        db.commit()
        
        logger.info(f"✅ Credentials set for user: {user.email}")
        logger.info(f"   HL Wallet Address: {wallet[:20]}...")
        
        response = {
            "status": "success",
            "message": "Trading agent configured successfully",
            "agent_status": "starting",
            "note": "Your key is saved. Open your dashboard and press Start.",
            "email": user.email,
            "entries_open": config.entries_open(user.id, user.email)
        }
        if blocked:
            note = MSG_SETUP_SUSPENDED
            if blocked == 'unpaid':
                note = MSG_SETUP_UNPAID if response["entries_open"] else MSG_SETUP_UNPAID_CLOSED
            response["agent_status"] = "paused"
            response["note"] = note
            warning = f"{warning} {note}" if warning else note
        if warning:
            response["warning"] = warning
        return response
        
    except HTTPException:
        raise  # Re-raise HTTP exceptions as-is
    except Exception as e:
        db.rollback()
        # Type only: the text of a database or signing error can carry key material
        logger.error(f"❌ Error setting up agent: {type(e).__name__}")
        raise HTTPException(status_code=500, detail=MSG_NOT_SAVED)


@router.get("/api/agent-status")
async def get_agent_status(
    x_api_key: str = Header(..., alias="X-API-Key"),
    db: Session = Depends(get_db)
):
    """
    Get customer's agent status
    
    Called by: Dashboard to show if agent is running
    Auth: Requires user API key
    """
    
    # Find user
    user = db.query(User).filter(User.api_key == x_api_key).first()
    if not user:
        raise HTTPException(status_code=401, detail="Invalid API key")
    
    # Check if credentials are set
    if not user.credentials_set:
        return {
            "agent_configured": False,
            "agent_active": False,
            "message": "Agent not configured. Please set up your Hyperliquid credentials.",
            "setup_url": "/setup",
            "api_wallet_expires_at": None,
            "days_remaining": None,
            "expired": False,
            "entries_open": config.entries_open(user.id, user.email),
            "entries_blocked_by_expiry": False,
            "start_blocked": user.start_block()
        }
    
    # -- API wallet expiry (timezone-aware, None-safe; legacy NULL = unknown, never "expired") --
    # Mirrors api_expiry_service.py:276-281: naive stored value treated as UTC, days_remaining
    # floors, and expired = days_remaining < 0 (the SAME boundary the expiry cron deactivates
    # the agent on) so this display flag can never contradict backend behavior. Try/except so a
    # malformed value never 500s this live customer endpoint; NULL yields (None, None, False).
    api_wallet_expires_at = None
    days_remaining = None
    expired = False
    entries_blocked_by_expiry = False       # display only: the trading loop makes its own check
    try:
        expiry = user.api_wallet_expires_at
        if expiry is not None:
            if expiry.tzinfo is None:
                expiry = expiry.replace(tzinfo=timezone.utc)
            now = datetime.now(timezone.utc)
            api_wallet_expires_at = expiry.isoformat()
            days_remaining = (expiry - now).days
            expired = days_remaining < 0
    except Exception as e:
        logger.warning(f"agent-status expiry calc failed for {getattr(user, 'email', '?')}: {e}")
        api_wallet_expires_at = None
        days_remaining = None
        expired = False
    # The loop's own rule and number (ENTRY_KEY_EXPIRING): no new entry this close to the expiry. Its own try, so
    # a failure here never changes the expiry answers above
    try:
        if api_wallet_expires_at is not None:
            import hosted_trading_loop
            entries_blocked_by_expiry = expiry - now < timedelta(days=hosted_trading_loop.ENTRY_MIN_KEY_DAYS)
    except Exception as e:
        logger.warning(f"agent-status entry-expiry calc failed for {getattr(user, 'email', '?')}: {type(e).__name__}")
        entries_blocked_by_expiry = False

    # Check if agent is active. start_blocked: what Start would answer (None, 'unpaid', 'suspended'), read only
    return {
        "agent_configured": True,
        "agent_active": user.agent_active,
        "agent_started_at": user.agent_started_at.isoformat() if user.agent_started_at else None,
        "agent_last_poll": user.agent_last_poll.isoformat() if user.agent_last_poll else None,
        "access_granted": user.access_granted,
        "email": user.email,
        "api_wallet_expires_at": api_wallet_expires_at,
        "days_remaining": days_remaining,
        "expired": expired,
        "entries_open": config.entries_open(user.id, user.email),
        "entries_blocked_by_expiry": entries_blocked_by_expiry,
        "start_blocked": user.start_block()
    }


@router.post("/api/stop-agent")
async def stop_agent(
    x_api_key: str = Header(..., alias="X-API-Key"),
    db: Session = Depends(get_db)
):
    """
    Stop customer's trading agent
    
    Called by: User dashboard when they want to pause trading
    Auth: Requires user API key
    
    NOTE: This only pauses the agent - credentials are preserved
    so users can easily restart without re-entering API keys.
    """
    
    # Find user
    user = db.query(User).filter(User.api_key == x_api_key).first()
    if not user:
        raise HTTPException(status_code=401, detail="Invalid API key")
    
    # Mark agent as inactive (but keep credentials!). One statement, so the overdue job cannot slip in between:
    # after a Stop, paying must not switch trading back on
    db.query(User).filter(User.id == user.id).update({
        User.agent_active: False,
        User.suspension_reason: case(
            (User.suspension_reason == 'Unpaid invoice - agent paused', 'Monthly fee overdue'),
            else_=User.suspension_reason),
    }, synchronize_session=False)
    
    # DON'T clear credentials - user can restart easily
    # If user wants full reset, they can go through setup again
    
    db.commit()
    
    logger.info(f"⏸️ Agent paused for user: {user.email}")
    
    return {
        "status": "success",
        "message": "Trading agent paused",
        "agent_active": False,
        "agent_configured": user.credentials_set  # Still configured!
    }


@router.post("/api/start-agent")
async def start_agent(
    x_api_key: str = Header(..., alias="X-API-Key"),
    db: Session = Depends(get_db)
):
    """
    Start/resume customer's trading agent
    
    Called by: User dashboard when they want to start/resume trading
    Auth: Requires user API key
    
    NOTE: Agent must already be configured with credentials.
    If not configured, directs user to /setup page.
    """
    
    # Find user
    user = db.query(User).filter(User.api_key == x_api_key).first()
    if not user:
        raise HTTPException(status_code=401, detail="Invalid API key")
    
    # Check if credentials are set
    if not user.credentials_set:
        return {
            "status": "error",
            "message": "Agent not configured. Please set up your Hyperliquid credentials first.",
            "redirect": "/setup"
        }
    
    blocked = user.refresh_access()
    if blocked:
        db.commit()
        message = MSG_START_SUSPENDED
        if blocked == 'unpaid':
            message = MSG_START_UNPAID if config.entries_open(user.id, user.email) else MSG_START_UNPAID_CLOSED
        return {
            "status": "error",
            "message": message,
            "agent_active": bool(user.agent_active),
            "agent_configured": True
        }
    
    # Activate agent
    user.agent_active = True
    user.agent_started_at = datetime.utcnow()
    
    db.commit()
    
    logger.info(f"▶️ Agent started for user: {user.email}")
    
    opened = config.entries_open(user.id, user.email)
    return {
        "status": "success",
        "message": "Trading agent started" if opened else f"Trading agent started. {config.MSG_ENTRIES_CLOSED}",
        "agent_active": True,
        "agent_configured": True,
        "entries_open": opened
    }


# ==================== PAYMENT ENDPOINTS ====================

@router.get("/api/pay/{api_key}")
async def create_payment_page(
    api_key: str,
    db: Session = Depends(get_db)
):
    """
    Generate payment page for user
    
    Called by: User clicking payment link
    Public: No auth required (uses API key in URL)
    
    DEPRECATED: This endpoint is legacy. The 30-day billing system in 
    billing_service_30day.py now automatically creates invoices via Coinbase Commerce.
    Kept for backwards compatibility but should not be used for new integrations.
    """
    # Find user
    user = db.query(User).filter(User.api_key == api_key).first()
    if not user:
        raise HTTPException(status_code=404, detail="User not found")
    
    # Check if payment needed (30-day billing system)
    pending_amount = user.pending_invoice_amount or 0
    if pending_amount <= 0:
        return {
            "message": "No payment due",
            "current_cycle_profit": user.current_cycle_profit or 0,
            "access_granted": user.access_granted,
            "note": "Invoices are automatically created at the end of each 30-day billing cycle"
        }
    
    # If user already has a pending invoice, return that
    if user.pending_invoice_id:
        return {
            "message": "Invoice already exists",
            "pending_invoice_id": user.pending_invoice_id,
            "amount": pending_amount,
            "due_date": user.invoice_due_date.isoformat() if user.invoice_due_date else None,
            "note": "Pay existing invoice - new invoices created automatically at cycle end"
        }
    
    return {"message": "Your invoice is not ready yet. Please contact support.", "amount": pending_amount}


@router.post("/api/payments/webhook")
async def coinbase_webhook_legacy(request: Request):
    """The old webhook address (Coinbase may still be pointed at it): the billing webhook handles it."""
    from billing_endpoints_30day import coinbase_webhook
    return await coinbase_webhook(request)


# ==================== ADMIN ENDPOINTS ====================

@router.get("/api/admin/stats")
async def get_system_stats(
    db: Session = Depends(get_db),
    _: bool = Depends(verify_master_key)
):
    """
    Get system-wide statistics
    
    Called by: Admin dashboard
    Auth: Requires MASTER_API_KEY
    """
    from sqlalchemy import func
    
    total_users = db.query(User).count()
    active_users = db.query(User).filter(User.access_granted == True).count()
    suspended_users = db.query(User).filter(User.access_granted == False).count()
    
    total_trades = db.query(Trade).count()
    total_profit = db.query(func.sum(Trade.profit_usd)).scalar() or 0
    total_fees = db.query(func.sum(Trade.fee_charged)).scalar() or 0
    
    total_signals = db.query(Signal).count()
    
    return {
        "users": {
            "total": total_users,
            "active": active_users,
            "suspended": suspended_users
        },
        "trading": {
            "total_signals": total_signals,
            "total_trades": total_trades,
            "total_profit": total_profit,
            "total_fees_collected": total_fees
        },
        "updated_at": datetime.utcnow().isoformat()
    }


# ═══════════════════════════════════════════════════════════════════════════════
# MONITORING ENDPOINTS - For agent heartbeats, errors, and event logging
# ═══════════════════════════════════════════════════════════════════════════════

class HeartbeatRequest(BaseModel):
    """Heartbeat from running agent"""
    api_key: str
    status: Optional[str] = "alive"
    details: Optional[Dict] = None


class ErrorLogRequest(BaseModel):
    """Error report from agent"""
    api_key: str
    error_type: str
    error_message: str
    context: Optional[Dict] = None


class AgentEventRequest(BaseModel):
    """General agent event"""
    api_key: str
    event_type: str
    event_data: Optional[Dict] = None


@router.post("/api/heartbeat")
async def receive_heartbeat(request: HeartbeatRequest):
    """
    Receive heartbeat from running trading agent.
    
    Called by: Trading agent every 60 seconds
    Purpose: Let admin dashboard know agent is alive
    
    Status displayed in admin:
    - 🟢 Active (heartbeat < 5 min ago)
    - 🟠 Idle (heartbeat 5-60 min ago)
    - 🟡 Ready (no recent heartbeat but configured)
    """
    try:
        from admin_dashboard import log_agent_event
        
        log_agent_event(
            api_key=request.api_key,
            event_type="heartbeat",
            event_data={
                "status": request.status,
                "timestamp": datetime.utcnow().isoformat(),
                **(request.details or {})
            }
        )
        
        return {
            "status": "ok",
            "message": "Heartbeat received",
            "server_time": datetime.utcnow().isoformat()
        }
        
    except Exception as e:
        logger.error(f"Failed to log heartbeat: {e}")
        return {"status": "error", "message": str(e)}


@router.post("/api/log-error")
async def receive_error_log(request: ErrorLogRequest):
    """
    Receive error report from agent for troubleshooting.
    
    Common error_types:
    - hl_auth_failed: HL credentials invalid
    - trade_failed: Trade execution failed
    - api_error: Nike Rocket API communication error
    - signal_expired: Signal too old to execute
    - insufficient_balance: Not enough funds
    """
    try:
        from admin_dashboard import log_error
        
        log_error(
            api_key=request.api_key,
            error_type=request.error_type,
            error_message=request.error_message,
            context=request.context
        )
        
        logger.warning(f"⚠️ Error logged for {request.api_key[:15]}...: {request.error_type}")
        
        return {
            "status": "ok",
            "message": "Error logged",
            "error_type": request.error_type
        }
        
    except Exception as e:
        logger.error(f"Failed to log error: {e}")
        return {"status": "error", "message": str(e)}


@router.post("/api/log-event")
async def receive_agent_event(request: AgentEventRequest):
    """
    Receive general agent event for monitoring.
    
    Common event_types:
    - agent_start: Agent started running
    - agent_stop: Agent stopped gracefully
    - hl_auth_success: HL credentials validated
    - trade_executed: Trade was executed successfully
    - signal_received: New signal received from API
    """
    try:
        from admin_dashboard import log_agent_event
        
        log_agent_event(
            api_key=request.api_key,
            event_type=request.event_type,
            event_data=request.event_data
        )
        
        logger.info(f"📝 Event logged for {request.api_key[:15]}...: {request.event_type}")
        
        return {
            "status": "ok",
            "message": "Event logged",
            "event_type": request.event_type
        }
        
    except Exception as e:
        logger.error(f"Failed to log event: {e}")
        return {"status": "error", "message": str(e)}


@router.get("/api/agent-logs")
async def get_agent_logs(
    user: User = Depends(verify_user_key),
    limit: int = 50
):
    """Get recent agent logs for a specific user."""
    try:
        import psycopg2
        DATABASE_URL = os.getenv("DATABASE_URL")
        
        conn = psycopg2.connect(DATABASE_URL)
        cur = conn.cursor()
        
        cur.execute("""
            SELECT timestamp, event_type, event_data
            FROM agent_logs
            WHERE api_key = %s
            ORDER BY timestamp DESC
            LIMIT %s
        """, (user.api_key, limit))
        
        logs = []
        for row in cur.fetchall():
            logs.append({
                "timestamp": row[0].isoformat() if row[0] else None,
                "event_type": row[1],
                "event_data": row[2]
            })
        
        cur.close()
        conn.close()
        
        return {"status": "success", "logs": logs, "count": len(logs)}
        
    except Exception as e:
        logger.error(f"Failed to get agent logs: {e}")
        return {"status": "error", "message": str(e), "logs": []}


@router.get("/api/my-errors")
async def get_my_errors(
    user: User = Depends(verify_user_key),
    hours: int = 24,
    limit: int = 20
):
    """Get recent errors for a specific user."""
    try:
        import psycopg2
        DATABASE_URL = os.getenv("DATABASE_URL")
        
        conn = psycopg2.connect(DATABASE_URL)
        cur = conn.cursor()
        
        cur.execute("""
            SELECT timestamp, error_type, error_message, context
            FROM error_logs
            WHERE api_key = %s
            AND timestamp > NOW() - INTERVAL '%s hours'
            ORDER BY timestamp DESC
            LIMIT %s
        """, (user.api_key, hours, limit))
        
        errors = []
        for row in cur.fetchall():
            errors.append({
                "timestamp": row[0].isoformat() if row[0] else None,
                "error_type": row[1],
                "error_message": row[2],
                "context": row[3]
            })
        
        cur.close()
        conn.close()
        
        return {"status": "success", "errors": errors, "count": len(errors)}
        
    except Exception as e:
        logger.error(f"Failed to get errors: {e}")
        return {"status": "error", "message": str(e), "errors": []}


# Export router
__all__ = ["router"]
