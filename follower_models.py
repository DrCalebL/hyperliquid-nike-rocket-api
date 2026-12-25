"""
Nike Rocket Hyperliquid Follower System - Database Models
==========================================================

Hyperliquid follower models.
Supports:
- Encrypted storage of Hyperliquid wallet credentials
- Signal delivery tracking
- Trade/P&L tracking
- 30-day rolling billing

Author: Nike Rocket Team
"""

from sqlalchemy import Column, Integer, BigInteger, String, Float, Boolean, DateTime, ForeignKey, Text, Numeric, UniqueConstraint, Double, func, text
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.orm import relationship, sessionmaker
from datetime import datetime, timedelta
from cryptography.fernet import Fernet
import os

from config import get_fee_rate, get_tier_display

Base = declarative_base()

# suspensions that paying (or a waive) lifts; any other suspension is the admin's alone
BILLING_REASONS = ('Unpaid invoice - agent paused', 'Monthly fee overdue')

# Encryption key for credentials
ENCRYPTION_KEY = os.getenv("CREDENTIALS_ENCRYPTION_KEY")
if ENCRYPTION_KEY:
    cipher = Fernet(ENCRYPTION_KEY.encode())
else:
    cipher = None


class User(Base):
    """Follower user model - WITH ENCRYPTED HYPERLIQUID CREDENTIALS"""
    __tablename__ = "follower_users"
    
    id = Column(Integer, primary_key=True, index=True)
    api_key = Column(String, unique=True, index=True, nullable=False)
    email = Column(String, unique=True, nullable=False)
    
    # User tier for fee rates
    fee_tier = Column(String, default='standard')
    
    # Encrypted Hyperliquid credentials
    hl_private_key_encrypted = Column(Text, nullable=True)
    hl_wallet_address = Column(String, nullable=True)  # Public wallet address (non-sensitive)
    credentials_set = Column(Boolean, default=False)
    
    # Agent status
    agent_active = Column(Boolean, default=False)
    agent_started_at = Column(DateTime, nullable=True)
    agent_last_poll = Column(DateTime, nullable=True)
    
    # Access control
    access_granted = Column(Boolean, default=True)
    suspended_at = Column(DateTime, nullable=True)
    suspension_reason = Column(String, nullable=True)
    
    # Account tracking
    created_at = Column(DateTime, default=datetime.utcnow)
    last_login = Column(DateTime, nullable=True)
    
    # 30-Day Rolling Billing (current cycle)
    billing_cycle_start = Column(DateTime, nullable=True)
    current_cycle_profit = Column(Float, default=0.0)
    current_cycle_trades = Column(Integer, default=0)
    
    # Pending invoice
    pending_invoice_id = Column(String, nullable=True)
    pending_invoice_amount = Column(Float, default=0.0)
    invoice_due_date = Column(DateTime, nullable=True)
    
    # Tier change scheduling
    next_cycle_fee_tier = Column(String, nullable=True)
    
    # All-time tracking
    total_profit = Column(Float, default=0.0)
    total_trades = Column(Integer, default=0)
    total_fees_paid = Column(Float, default=0.0)
    
    # Portfolio tracking
    portfolio_initialized = Column(Boolean, default=False)
    initial_capital = Column(Float, default=0.0)
    last_known_balance = Column(Numeric, nullable=True)
    started_tracking_at = Column(DateTime, nullable=True)
    
    # API wallet expiry tracking
    api_wallet_expires_at = Column(DateTime, nullable=True)
    api_expiry_last_reminder_days = Column(Integer, nullable=True)  # Last reminder threshold sent

    # BNB hold opt-out. server_default too: raw inserts name only some columns. Readers use COALESCE(x, true).
    hold_enabled = Column(Boolean, default=True, server_default=text('true'))
    
    # Relationships
    signal_deliveries = relationship("SignalDelivery", back_populates="user")
    trades = relationship("Trade", back_populates="user")
    payments = relationship("Payment", back_populates="user")
    
    def set_hl_credentials(self, private_key: str, wallet_address: str):
        """Encrypt and store Hyperliquid credentials"""
        if not cipher:
            raise Exception("Encryption key not configured")
        
        self.hl_private_key_encrypted = cipher.encrypt(private_key.encode()).decode()
        self.hl_wallet_address = wallet_address
        self.credentials_set = True
    
    def get_hl_credentials(self):
        """Decrypt and return Hyperliquid credentials"""
        if not self.credentials_set or not cipher:
            return None, None
        
        try:
            private_key = cipher.decrypt(self.hl_private_key_encrypted.encode()).decode()
            return private_key, self.hl_wallet_address
        except Exception:
            return None, None
    
    def check_payment_status(self) -> bool:
        """Check if user has access (30-day billing system)"""
        if not self.pending_invoice_id:
            return True
        if not self.invoice_due_date:
            return True
        
        from config import utc_now
        now = utc_now()
        
        due_date = self.invoice_due_date
        if due_date.tzinfo is None:
            from datetime import timezone
            due_date = due_date.replace(tzinfo=timezone.utc)
        
        return now <= due_date

    def refresh_access(self):
        """None = may trade; 'unpaid' = an invoice is overdue; 'suspended' = only the admin can lift it.
        Lifts a billing suspension once nothing is overdue. The caller commits."""
        if not self.check_payment_status():
            return 'unpaid'
        if self.suspension_reason in BILLING_REASONS:
            self.access_granted, self.suspended_at, self.suspension_reason = True, None, None
        return None if self.access_granted else 'suspended'

    def start_block(self):
        """What refresh_access would answer, read only (nothing is written): None, 'unpaid' or 'suspended'.
        A billing suspension with nothing overdue is None, because Start lifts it."""
        if not self.check_payment_status():
            return 'unpaid'
        if self.suspension_reason in BILLING_REASONS or self.access_granted:
            return None
        return 'suspended'

    def blocks_new_account(self):
        """Why the exchange account of this user may not move to another user: 'owes', 'suspended' or None."""
        if self.pending_invoice_id or ((self.current_cycle_profit or 0) > 0 and self.fee_percentage > 0):
            return 'owes'
        if not self.access_granted and self.suspension_reason not in BILLING_REASONS:
            return 'suspended'
        return None
    
    @property
    def fee_percentage(self) -> float:
        return get_fee_rate(self.fee_tier)
    
    @property
    def fee_tier_display(self) -> str:
        return get_tier_display(self.fee_tier)


class Signal(Base):
    """Trading signal from master algorithm"""
    __tablename__ = "signals"
    
    id = Column(Integer, primary_key=True, index=True)
    signal_id = Column(String, unique=True, index=True, nullable=False)
    
    # Signal details
    action = Column(String, nullable=False)  # BUY or SELL
    symbol = Column(String, nullable=False)
    entry_price = Column(Float, nullable=False)
    stop_loss = Column(Float, nullable=False)
    take_profit = Column(Float, nullable=True)             # NULL: a hold has no take profit
    leverage = Column(Float, default=1.0)
    
    # Risk percentage
    risk_pct = Column(Float, default=0.02)
    
    # Market context
    timeframe = Column(String, nullable=True)
    trend_strength = Column(Float, nullable=True)
    volatility = Column(Float, nullable=True)
    notes = Column(String, nullable=True)

    # Timing
    created_at = Column(DateTime, default=datetime.utcnow, index=True)
    expires_at = Column(DateTime, nullable=True)

    # T1 CLOSE (protocol 2): the master's trade id (32 lowercase hex). NULL for v1 entries; unique when set
    # (partial index ux_signals_master_trade_id, main.py migration). A CLOSE matches positions ONLY through it.
    master_trade_id = Column(String(32), nullable=True)

    # BNB hold (wave 3): 't1' (ADA) or 'hold'. Readers use COALESCE(strategy, 't1').
    strategy = Column(String(8), default='t1', server_default='t1')
    hold_r_b = Column(Double, nullable=True)
    hold_n2 = Column(Double, nullable=True)
    hold_leader_trade_id = Column(String(64), nullable=True)
    hold_leader_entry_ms = Column(BigInteger, nullable=True)

    # Relationships
    deliveries = relationship("SignalDelivery", back_populates="signal")


class SignalDelivery(Base):
    """Tracks signal delivery to each user"""
    __tablename__ = "signal_deliveries"
    
    id = Column(Integer, primary_key=True, index=True)
    signal_id = Column(Integer, ForeignKey("signals.id"), nullable=False)
    user_id = Column(Integer, ForeignKey("follower_users.id"), nullable=False)
    
    # Delivery tracking
    delivered_at = Column(DateTime, default=datetime.utcnow)
    acknowledged = Column(Boolean, default=False)
    acknowledged_at = Column(DateTime, nullable=True)
    
    # Execution tracking
    executed = Column(Boolean, default=False)
    executed_at = Column(DateTime, nullable=True)
    execution_price = Column(Float, nullable=True)
    
    # Failure tracking
    failed = Column(Boolean, default=False)
    failure_reason = Column(String, nullable=True)
    retry_count = Column(Integer, default=0)
    offer_ms = Column(BigInteger, nullable=True)           # hold only: which offer made this delivery

    # Relationships
    signal = relationship("Signal", back_populates="deliveries")
    user = relationship("User", back_populates="signal_deliveries")


class OpenPosition(Base):
    """Tracks open positions waiting for TP or SL to fill"""
    __tablename__ = "open_positions"
    
    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("follower_users.id"), nullable=False)
    signal_id = Column(Integer, ForeignKey("signals.id"), nullable=True)
    
    # Hyperliquid order tracking
    entry_order_id = Column(String, nullable=False)
    tp_order_id = Column(String, nullable=True)
    sl_order_id = Column(String, nullable=True)
    
    # Position details
    symbol = Column(String, nullable=False)  # BTC/USDT format (API format)
    hl_coin = Column(String, nullable=True)  # Hyperliquid coin e.g. "BTC"
    side = Column(String, nullable=False)  # BUY or SELL
    quantity = Column(Float, nullable=False)
    leverage = Column(Float, default=1.0)
    
    # Actual fill price from exchange (may differ from signal due to slippage)
    entry_fill_price = Column(Float, nullable=True)
    
    # Target prices from signal
    target_tp = Column(Float, nullable=True)               # NULL: a hold has no take profit
    target_sl = Column(Float, nullable=False)
    
    # Timing
    opened_at = Column(DateTime, default=datetime.utcnow)
    first_fill_at = Column(DateTime, nullable=True)
    last_fill_at = Column(DateTime, nullable=True)
    
    # Status: open, closed, closed_manual, needs_review, error
    status = Column(String, default='open')

    # T1 CLOSE: execute_close writes exit_hint='TIME' before its reduce-only close and adds every fill of that close
    # to close_fill_qty (cumulative); position_monitor labels the exit TIME only when both are set.
    exit_hint = Column(String(16), nullable=True)
    close_fill_qty = Column(Numeric, nullable=True)

    # true = written by a build that sends a client order id with every entry, so "no order by those ids" proves
    # nothing was entered. NULL = an older row (judged by its fills). Set by the pre-row INSERT itself.
    entry_cloids = Column(Boolean, nullable=True)

    # BNB hold (wave 3): 't1' or 'hold'. Readers use COALESCE(kind, 't1').
    kind = Column(String(8), default='t1', server_default='t1')
    # what the CLOSE job itself sold (close_fill_qty is the total of all counted sales)
    close_job_fill_qty = Column(Numeric, nullable=True)

    # Relationships
    user = relationship("User")


class MasterClose(Base):
    """T1 CLOSE (protocol 2): one row per master CLOSE received; the primary key makes the receipt idempotent."""
    __tablename__ = "master_closes"

    master_trade_id = Column(String(32), primary_key=True)
    symbol = Column(String, nullable=False)
    side = Column(String(4), nullable=False)            # side of the ENTRY being closed: BUY | SELL
    reason = Column(String(32), nullable=False)         # 'time_exit'
    master_closed_ms = Column(BigInteger, nullable=False)
    received_at = Column(DateTime, default=datetime.utcnow)
    matched = Column(Integer, default=0)                # followers_matched at first receipt


class CloseJob(Base):
    """T1 CLOSE: one job per matched open_positions row (status pending/deferred/done/failed/skipped/expired)."""
    __tablename__ = "close_jobs"

    position_id = Column(Integer, ForeignKey("open_positions.id"), primary_key=True)
    user_id = Column(Integer, ForeignKey("follower_users.id"), nullable=False)
    master_trade_id = Column(String(32), nullable=False, index=True)
    status = Column(String(16), nullable=False, default='pending', index=True)
    attempts = Column(Integer, nullable=False, default=0)
    last_error = Column(Text, nullable=True)
    # the close order committed before it is sent (its fill not yet in close_fill_qty); NULL = none outstanding
    pending_cloid = Column(String(34), nullable=True)
    pending_qty = Column(Numeric, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow)


class HoldOffer(Base):
    """BNB hold: one row per offer received; (master_trade_id, offer_ms) makes the receipt idempotent."""
    __tablename__ = "hold_offers"

    master_trade_id = Column(String(32), primary_key=True)
    offer_ms = Column(BigInteger, primary_key=True, autoincrement=False)
    offer_kind = Column(String(8), nullable=False)
    received_at = Column(DateTime, nullable=False, default=datetime.utcnow, server_default=func.now())
    delivered = Column(Integer, nullable=False, default=0, server_default=text('0'))


class HoldSitout(Base):
    """BNB hold: this user takes no further offer of this trade."""
    __tablename__ = "hold_sitouts"

    user_id = Column(Integer, primary_key=True, autoincrement=False)
    master_trade_id = Column(String(32), primary_key=True)
    reason = Column(String(32), nullable=False)            # STOPPED_OUT | NEEDS_REVIEW | REVIEW_DELETED
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow, server_default=func.now())


class PositionFill(Base):
    """Audit trail of individual execution fills from exchange"""
    __tablename__ = "position_fills"
    __table_args__ = (
        UniqueConstraint('user_id', 'fill_id', name='uq_position_fills_user_fill'),
    )
    
    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("follower_users.id"), nullable=False)
    position_id = Column(Integer, ForeignKey("open_positions.id"), nullable=True)
    
    # Fill identifiers
    hl_order_id = Column(String, nullable=True)  # HL order oid
    fill_id = Column(String, nullable=False)  # Unique fill/trade ID
    
    # Fill details
    symbol = Column(String, nullable=False)
    side = Column(String, nullable=False)  # buy or sell
    price = Column(Float, nullable=False)
    quantity = Column(Float, nullable=False)
    cost = Column(Float, nullable=True)
    
    # Timing
    fill_timestamp = Column(DateTime, nullable=True)
    recorded_at = Column(DateTime, default=datetime.utcnow)
    
    # Source
    source = Column(String, default='hl_api')


class PortfolioSnapshot(Base):
    """Balance snapshots for deposit/withdrawal detection"""
    __tablename__ = "portfolio_snapshots"
    
    id = Column(Integer, primary_key=True, index=True)
    follower_user_id = Column(Integer, ForeignKey("follower_users.id"), nullable=False)
    
    balance_usd = Column(Float, nullable=False)
    recorded_at = Column(DateTime, default=datetime.utcnow, index=True)


class PortfolioTransaction(Base):
    """Detected deposits and withdrawals"""
    __tablename__ = "portfolio_transactions"
    
    id = Column(Integer, primary_key=True, index=True)
    follower_user_id = Column(Integer, ForeignKey("follower_users.id"), nullable=True)
    user_id = Column(String, nullable=True)  # api_key for lookup
    
    transaction_type = Column(String, nullable=False)  # deposit, withdrawal, initial
    amount = Column(Float, nullable=False)
    detection_method = Column(String, nullable=True)  # automatic, manual
    detected_at = Column(DateTime, default=datetime.utcnow)
    notes = Column(String, nullable=True)


class Trade(Base):
    """Completed trade record"""
    __tablename__ = "trades"
    
    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("follower_users.id"), nullable=False)
    signal_id = Column(String, nullable=True)  # String to match position monitor
    
    # Trade identifiers
    trade_id = Column(String, unique=True, nullable=False)
    hl_order_id = Column(String, nullable=True)  # HL entry order ID
    
    # Timing
    opened_at = Column(DateTime, nullable=False)
    closed_at = Column(DateTime, nullable=False, index=True)
    
    # Trade details
    symbol = Column(String, nullable=False)
    side = Column(String, nullable=False)
    
    entry_price = Column(Float, nullable=False)
    exit_price = Column(Float, nullable=False)
    position_size = Column(Float, nullable=False)
    leverage = Column(Float, default=1.0)
    
    # P&L
    profit_usd = Column(Float, nullable=False)
    profit_percent = Column(Float, nullable=True)
    
    # Exit type (TP, SL, MANUAL, UNKNOWN)
    exit_type = Column(String, nullable=True)
    
    # Fee tracking (30-day billing: always 0 per-trade)
    fee_charged = Column(Float, default=0.0)
    
    # Notes
    notes = Column(String, nullable=True)
    
    # Relationships
    user = relationship("User", back_populates="trades")


class Payment(Base):
    """Payment record"""
    __tablename__ = "payments"
    
    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("follower_users.id"), nullable=False)
    
    amount_usd = Column(Float, nullable=False)
    currency = Column(String, default="USD")
    
    coinbase_charge_id = Column(String, unique=True, nullable=True)
    status = Column(String, default="pending")
    
    created_at = Column(DateTime, default=datetime.utcnow)
    completed_at = Column(DateTime, nullable=True)
    
    for_month = Column(String, nullable=True)
    profit_amount = Column(Float, default=0.0)
    tx_hash = Column(String, nullable=True)
    
    # Relationships
    user = relationship("User", back_populates="payments")


class SystemStats(Base):
    """System-wide statistics snapshot"""
    __tablename__ = "system_stats"
    
    id = Column(Integer, primary_key=True, index=True)
    
    total_users = Column(Integer, default=0)
    active_users = Column(Integer, default=0)
    suspended_users = Column(Integer, default=0)
    
    total_signals = Column(Integer, default=0)
    total_trades = Column(Integer, default=0)
    total_profit = Column(Float, default=0.0)
    total_fees_collected = Column(Float, default=0.0)
    
    snapshot_at = Column(DateTime, default=datetime.utcnow, index=True)


class BalanceSnapshot(Base):
    """Balance snapshots for equity curve tracking"""
    __tablename__ = "balance_snapshots"
    
    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("follower_users.id"), nullable=False)
    
    balance = Column(Float, nullable=False)
    snapshot_type = Column(String, default="auto")  # auto, deposit, withdrawal, initial
    
    created_at = Column(DateTime, default=datetime.utcnow, index=True)


class ErrorLog(Base):
    """Error logs for admin dashboard"""
    __tablename__ = "error_logs"
    
    id = Column(Integer, primary_key=True, index=True)
    api_key = Column(String, nullable=True)
    error_type = Column(String, nullable=False)
    error_message = Column(Text, nullable=True)
    context = Column(Text, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow, index=True)


def get_db_session(engine):
    Session = sessionmaker(bind=engine)
    return Session()


def init_db(engine):
    Base.metadata.create_all(bind=engine)
    print("✅ Database tables created successfully")
    
    from sqlalchemy import inspect
    inspector = inspect(engine)
    tables = inspector.get_table_names()
    
    required_tables = [
        'follower_users', 'signals', 'signal_deliveries',
        'trades', 'payments', 'system_stats', 'open_positions',
        'balance_snapshots', 'error_logs', 'position_fills',
        'portfolio_snapshots', 'portfolio_transactions',
        'master_closes', 'close_jobs', 'hold_offers', 'hold_sitouts'
    ]
    
    missing = [t for t in required_tables if t not in tables]
    if missing:
        print(f"⚠️ Missing tables: {missing}")
    else:
        print("✅ Database schema up to date")


__all__ = [
    'Base', 'User', 'Signal', 'SignalDelivery', 'OpenPosition', 'PositionFill',
    'Trade', 'Payment', 'SystemStats', 'BalanceSnapshot', 'ErrorLog',
    'PortfolioSnapshot', 'PortfolioTransaction', 'MasterClose', 'CloseJob',
    'HoldOffer', 'HoldSitout',
    'get_db_session', 'init_db'
]
