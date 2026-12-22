"""
Nike Rocket - HL Position Guardian (Wave 1 / Phase 0: spec C44, I12-I19, amendments A1, A2, A7)
==================================================================================================
The Hyperliquid follower had no guardian. This one runs two independent asyncio tasks:

RECOVERY LANE (every LANE_S=30 s, in EVERY GUARDIAN_MODE incl. 'off'; A1: its own task, charge-only I/O)
  Owns open_positions rows with status 'needs_recovery' (written by execute_trade after any post-entry failure,
  I19). With no such row it makes zero Hyperliquid calls.
  - enforce + valid row levels: the bracket invariant (bracket_guard.decide) re-places the SL, then the TP, and
    sets the row back to 'open' (guarded UPDATE, live qty + entryPx) once a decide() made while the user is not
    in flight wants nothing more, or closes when the mark is beyond the SL;
  - shadow/off, or invalid levels: today's Kraken legacy rule (market close -> 'closed'), except A7: a valid SL
    AND TP resting at the row's recorded levels restore the row to 'open' instead of closing;
  - flat: ended only after 240 s of confirmed flat (5 s CONFIRM re-reads), after cancelling the row's own leg ids.
  - M6 (billing): a row whose entry filled is never ended here, also after the lane's own market close: it goes
    'open' with the entry order, size and average price and position_monitor records it once. 'closed_manual' /
    'closed' only when nothing of ours filled; unreadable keeps the row (ROW_ENTRY_UNREADABLE).
  - P1: in shadow / off a resting SL of ours restores the row even without a TP (never a reason to close).
  QC Wave 1 (A1 bound): a tick is two-phase - every lane user is read and every row with a live position is acted
  on first; the flat rows' CONFIRM re-reads then share ONE FLAT_CONFIRM_S sleep (never 5 s per row). Each tick is
  cut off after LANE_STALL_S (critical GUARDIAN_LANE_STALL). QC round 2: phase 1 visits never-visited users
  first (newest row first), then the least recently started, and starts no new user after LANE_PHASE1_S
  (warning GUARDIAN_LANE_SLOW), so a slow or hung user never starves the rest and phase 2 still runs for the users
  it read; the guardian's Info / Exchange carry
  timeout=HL_TIMEOUT_S (QC round 2: a PLACE_SL that raised - e.g. that timeout - is an unknown outcome, settled by
  orderStatus on its client order id before any retry or close; SL_PLACE_UNKNOWN and no close while that is
  unreadable); a failed
  meta_and_asset_ctxs falls back to the cached marks, and BLIND_AFTER consecutive
  failures of it raise GUARDIAN_BLIND (lane and pass alike).

OWNERSHIP (parity 1.12): an order is ours only if its id is recorded on the row, or its client order id names one
of the pair's rows and the matching leg (cloid from frontend_open_orders, else orderStatus by oid: cached per oid,
at most CLOID_LOOKUPS per user-coin and round; unreadable = not ours). A customer's order may count as protection,
it is never adopted, replaced, cancelled or taken for our entry, and never costs the position one of our stops.
A 'pending-entry' row with a live position is decided by the status and fills of its three entry cloids. All
absent is 'not entered' only for a row whose pre-row INSERT set entry_cloids (a build that sends them); a row
without the marker keeps the fills proof.

OUR SHARE (parity 1.13): the size protected is row quantity - close_fill_qty - the proven fills of our SL / TP (and
CLOSE) orders, read when a fill could have happened (from a day before opened_at; after an unreadable read the row
waits, up to 10 min). Nothing left = no order of any kind (a needs_recovery row goes to 'open' for position_monitor
to record). Units beyond it are the customer's: never covered, never sold; an SL / TP of ours larger than the
remainder is replaced (the SL only once its replacement is planned or a right-sized one rests), and a close sends
our remainder only. A BNB HOLD row (open_positions.kind='hold', wave 3) has a stop and no take profit. It is sold by price only on a mark
read right before the sale and at or past its stop, and a stop that cannot be placed on an 'open' hold alarms and is
tried again, never sold. A CLOSE job makes only its own coin busy; an in-flight token and a fresh acknowledgment
still make the whole user busy.

Unreadable fills with no proof that nothing of ours filled (both recorded legs resting in full):
a reduce-only SL of at most the remainder, not recorded on the row, and nothing else - one per row, under a
fixed client order id that any process can ask HL about (the next fixed one, BLIND_SL_TRIES in all, only after HL
rejected the one before). The row quantity is what our entry order filled (down only
once that order is no longer open), and a proven zero crossing ends our share whatever else is unreadable.
Beside a CLOSE job that waits with nothing sent only the SL is placed or repaired: no TP, no close.

PASS (a tick every PASS_S=120 s; shadow = log-only 'GUARDIAN_WOULD_*', enforce = acts; 'off' = none)
  Every tick: users with an 'open' row, from one shared resume index. Every FULL_EVERY=2nd tick: everyone - those
  first, then (own index) other active users and users with a row closed in the last 60 min not yet verified clean;
  when others wait, the open-row part ends at OPEN_SHARE of the tick's time and weight. A tick that a signal's 180 s
  window would hit waits until that window ends (GUARDIAN_PASS_DEFERRED_SIGNAL), then runs whatever arrived
  meanwhile: at most one deferral in a row. A tick that runs out raises GUARDIAN_BUDGET and resumes there.
  Capacity, simulated at 0.15 s a call over 16 ticks (tests/test_wave2_fixes.py): 25 open-row users fit one tick.
  Worst seconds between two looks at one of them, with 0 / 300 other users: 25 rowed 120 / 240, 26 rowed
  180 / 180, 40 rowed 240 / 240, 60 rowed 300 / 360; all 300 others are reached. follower_guard's row
  policy: one consistent active row per (user, coin), else ROW_AMBIGUOUS (alarm only); only service-placed oids
  are cancelled; an 'open' row on a flat coin is left to position_monitor; rowless positions only alarm.

Reads: a user with a row to check gets no 2-weight screen; frontend_open_orders FIRST, user_state SECOND (I1), with the wallet address and the guardian's own lazily
built Info, on the guardian's own 2-thread executor. Full-pass reads wait on hl_rate.acquire_background; lane
reads and every mutation only charge (A1, I18). An Exchange is built only for a mutation, with cached meta and
spot_meta so the SDK constructor makes no request (R3-M3). A reappearing position after confirmed flats is
judged by user_fills_by_time (R3-M6; A2: fills since max(first flat - 60 s, row.opened_at), never the row's own
entry order) - the lane and the pass apply the same rule. Every decide() call passes
level_policy=follower_guard.DECIDE_LEVEL_POLICY (A10: followers replace service legs away from the row levels);
every lane tick reports follower_guard.drain_expired() as INFLIGHT_TOKEN_EXPIRED (A6).
ALARMS AND STALE PLANS (parity 2.2): in shadow any wanted SL or close is GUARDIAN_SHADOW_SL_MISSING (missing /
  short / moved). The position is re-read right before an SL / TP is sent: nothing on our side = nothing sent (a leg
  on a flat account blocks later entries); unreadable = the SL is sent, the TP is not. A leg cancel that fails on a
  flat recovery row is GUARDIAN_RECOVERY_CANCEL_FAILED. Every lane tick, in every mode: an 'open' row older than
  170 h whose trade the master never closed is GUARDIAN_T1_ROW_PAST_MAX_HOLD, once a day (error_logs remembers).

Alarms: error_logs rows 'GUARDIAN_<CODE>' (codes already named GUARDIAN_* are not prefixed twice); critical
codes also notify_admin, deduped per (user, coin, code) per hour.
"""
import asyncio
import functools
import inspect
import logging
import math
import os
import time
import types
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal

from hyperliquid.info import Info
from hyperliquid.exchange import Exchange
from hyperliquid.utils import constants
from eth_account import Account
from cryptography.fernet import Fernet

import bracket_guard as bg
import close_guard
import follower_guard
import hl_orders
import hl_rate
from follower_guard import (ACTIVE_STATUSES, filter_actions, real_oid, rec_from_row, row_side, row_ts,
                            select_row, service_oids)
from hosted_trading_loop import (PENDING_ENTRY_ID, USE_TESTNET, coin_entry_px, coin_szi, convert_symbol_to_hl, coin_entries,
                                 exchange_ctor_takes_meta, floor_to_lot, hl_close_with_verification,
                                 log_error_to_db, ENTRY_MAX_ATTEMPTS, ENTRY_START_MAX_S,
                                 CLOSE_LADDER, _send_rung)
import hosted_trading_loop as htl
import order_utils
from position_monitor import (FillsBackoff, entry_average, fetch_fills, fills_window_start,
                              first_fill_ms, is_hold, own_exit, share_view, zero_crossing_ms)
from order_utils import (cancel_order_verified, cancel_superseded, notify_admin, resolve_call, sl_order_type,
                         tp_order_type)

logger = logging.getLogger('POSITION_GUARDIAN')

MODES = ('off', 'shadow', 'enforce')
START_DELAY_S = 45.0
LANE_S = 30.0
PASS_S = 120.0                   # one tick of the pass, and its read budget
FULL_EVERY = 2                   # every second tick reads everyone, the others only the users with an 'open' row
OPEN_SHARE = 0.8                 # of an everyone tick's time and weight, for the open-row users when others wait
SIGNAL_WINDOW_S = 180.0          # a tick due this soon after a signal waits, once, until the window ends
MAX_HOLD_H = 170                 # the master closes a T1 trade at 168 h
WEIGHT_LOG_S = 300.0
ALARM_DEDUP_S = 3600.0
RECENT_CLOSED_S = 3600.0
CANNOT_TRADE_S = 3600.0
POOL_WORKERS = 2
BLIND_AFTER = 3
SEND_STUCK_S = 60.0             # a stop send still in its thread after this is alarmed (never cancelled, never re-sent)
HL_TIMEOUT_S = 10.0              # QC: requests timeout for the guardian's Info / Exchange (the SDK default is None)
LANE_STALL_S = 150.0             # QC: a lane tick running longer is cut off with a critical GUARDIAN_LANE_STALL
LANE_PHASE1_S = 90.0             # QC round 2: phase 1 starts no new user after this (warning GUARDIAN_LANE_SLOW)
MARKS_FRESH_S = 120.0            # QC: cached marks older than this never serve as the CLOSE-by-price reference
SL_YIELDED = 'yielded'           # CA-B8-1: _place_sl's third outcome (the user went in flight between attempts)
SL_FLAT = 'flat'                 # parity 2.2: nothing on our side any more, so nothing was sent
SL_UNKNOWN = 'unknown'           # QC round 2: a timed-out SL whose re-read failed too (may rest: never close)
PLACE_UNKNOWN = 'place-unknown'  # QC round 2: _find_placed_sl's outcome when orderStatus cannot be read
UNKNOWN_RECHECK_S = 1.0          # pause before orderStatus settles a placement with an unknown outcome
TP_PLACE_ATTEMPTS = 3            # as Kraken
ENTRY_PROOF_S = 180.0            # a pre-row's entry order must have started filling this soon after opened_at
ENTRY_PROOF_PAD_S = 30.0         # fills are read from this long before opened_at (clock skew)
# The latest an entry order of a row can expire, counted from opened_at: opened_at is backdated 1 s, no shot
# submits later than ENTRY_START_MAX_S (120 s) after the pre-row, the order expires 15 s after that; 30 s more for
# the database-to-app clock skew and a wait for the Exchange lock. 166 s, so resolve() can prove ABSENT from 171 s.
ENTRY_EXPIRY_BOUND_S = 1.0 + ENTRY_START_MAX_S + hl_orders.EXPIRES_IN_MS / 1000 + 30.0
USER_WEIGHT = 22                 # one rowed user: frontend_open_orders + user_state
CLOID_LOOKUPS = 8                # orderStatus-by-oid per user-coin and round: one account cannot use up the meter
CLOID_CACHE_MAX = 20000
# the stop placed while a row's fills are unreadable: no other SL of ours has these sequences (they are epoch ms)
BLIND_SL_SEQ = 0
BLIND_SL_TRIES = 5               # its successors (seq 1..4), used only after HL rejected every earlier one
UNSENT_EXPIRY_S = 20.0           # an order this process did not send has expired this long after its start
ENTRY_UNREAD_FREE = 3            # unreadable entry orders are asked again every tick this often, then back off
_UNREAD = object()
UNKNOWN_ENTRY_IDS = ('unknown', 'unknown-after-exception')     # the live build's markers for an unknown entry
GUARDIAN = hl_rate.GUARDIAN_SOURCE
EVENT_CODES = frozenset({'SL_REPAIRED', 'TP_REPAIRED', 'GUARDIAN_CLOSE', 'GUARDIAN_RECOVERY_CLOSE',
                         'GUARDIAN_RECOVERY_RESTORED', 'ROW_CLOSED_MANUAL'})
NOTIFY_CODES = frozenset({'GUARDIAN_RECOVERY_CLOSE', 'GUARDIAN_RECOVERY_RESTORED'})     # warning + notify

_ROW_COLS = ("op.id, op.user_id, op.signal_id, op.entry_order_id, op.tp_order_id, op.sl_order_id, op.symbol, "
             "op.hl_coin, op.side, op.quantity, op.leverage, op.entry_fill_price, op.target_tp, op.target_sl, "
             "op.opened_at, op.last_fill_at, op.status, op.entry_cloids, op.close_fill_qty, op.kind")
_USER_COLS = ("u.api_key, u.email, u.hl_private_key_encrypted, u.hl_wallet_address, u.agent_active, "
              "u.api_wallet_expires_at")
SQL_LANE_ROWS = ("/* hlg:lane_rows */ SELECT " + _ROW_COLS + ", " + _USER_COLS + " FROM open_positions op "
                 "JOIN follower_users u ON u.id = op.user_id WHERE op.status = 'needs_recovery' ORDER BY op.opened_at")
SQL_USER_ROWS = ("/* hlg:user_rows */ SELECT " + _ROW_COLS + " FROM open_positions op WHERE op.user_id = $1 AND "
                 "(op.status IN ('open', 'needs_recovery') OR op.opened_at > NOW() - INTERVAL '7 days') "
                 "ORDER BY op.opened_at DESC")
SQL_PASS_USERS = ("/* hlg:pass_users */ SELECT u.id AS user_id, " + _USER_COLS + " FROM follower_users u "
                  "WHERE u.hl_private_key_encrypted IS NOT NULL ORDER BY u.id")
SQL_PASS_ROWS = ("/* hlg:pass_rows */ SELECT " + _ROW_COLS + " FROM open_positions op WHERE "
                 "op.status IN ('open', 'needs_recovery') OR op.opened_at > NOW() - INTERVAL '7 days' "
                 "ORDER BY op.opened_at DESC")
SQL_BUSY = ("/* hlg:busy */ SELECT EXISTS (SELECT 1 FROM signal_deliveries WHERE user_id = $1 "
            "AND acknowledged_at > NOW() - INTERVAL '180 seconds' AND acknowledged_at <= NOW() + INTERVAL '5 seconds' AND ($2::timestamp IS NULL OR acknowledged_at > $2))")
# T1 CLOSE (spec 19.6): a user whose close job has an order out (pending_cloid, pending or deferred) or an attempt
# running (new, or started: last_error NULL, for at most CLOSE_BUSY_WINDOW_S), or a job done within that window, is
# busy like an in-flight token, so a full pass never re-places a leg execute_close cancelled. A job that WAITS with
# nothing sent does not count (the position could stay naked for hours): the guardian may then place or repair the
# SL, never a TP or a close (SQL_CLOSE_WAITING). A DEFERRED job counts, for a running attempt or as waiting, only
# once its row is 'open' again: on a needs_recovery row the recovery lane must stay free to resolve it.
_ROW_IS_OPEN = "EXISTS (SELECT 1 FROM open_positions op WHERE op.id = cj.position_id AND op.status = 'open')"
_JOB_WILL_RUN = "(cj.status = 'pending' OR (cj.status = 'deferred' AND " + _ROW_IS_OPEN + "))"
SQL_CLOSE_BUSY = ("/* hlg:close_busy */ SELECT EXISTS (SELECT 1 FROM close_jobs cj WHERE cj.user_id = $1 AND "
                  "((cj.status IN ('pending', 'deferred') AND cj.pending_cloid IS NOT NULL) OR "
                  "(" + _JOB_WILL_RUN + " AND cj.last_error IS NULL AND "
                  "cj.updated_at > NOW() - INTERVAL '%d seconds') OR "
                  "(cj.status = 'done' AND cj.updated_at > NOW() - INTERVAL '%d seconds')) "
                  # $2 = a coin: only the job of a row on that coin; NULL = any job of the user
                  "AND ($2::varchar IS NULL OR EXISTS (SELECT 1 FROM open_positions o WHERE o.id = cj.position_id "
                  "AND COALESCE(o.hl_coin, split_part(o.symbol, '/', 1)) = $2)))"
                  % (close_guard.CLOSE_BUSY_WINDOW_S, close_guard.CLOSE_BUSY_WINDOW_S))
SQL_CLOSE_WAITING = ("/* hlg:close_waiting */ SELECT EXISTS (SELECT 1 FROM close_jobs cj "
                     "WHERE cj.position_id = $1 AND " + _JOB_WILL_RUN + ")")
# seconds until the newest signal's window ends; NULL = no window open
SQL_ACK_LEFT = ("/* hlg:ack_left */ SELECT EXTRACT(EPOCH FROM (MAX(acknowledged_at) + INTERVAL '180 seconds' "
                "- NOW())) FROM signal_deliveries WHERE user_id = $1 "
                "AND acknowledged_at > NOW() - INTERVAL '180 seconds' AND acknowledged_at <= NOW() + INTERVAL '5 seconds'")     # until the user's window ends; NULL: none
SQL_SIGNAL_LEFT = ("/* hlg:signal_left */ SELECT EXTRACT(EPOCH FROM (MAX(created_at) + INTERVAL '180 seconds' "
                   "- NOW())) FROM signals WHERE created_at > NOW() - INTERVAL '180 seconds'")
# alarm only. No master_closes row for the trade = its CLOSE never arrived. The last clause is "once a day per row":
# the alarm's own error_logs row (context is TEXT or JSONB, by which module created the table)
SQL_PAST_MAX_HOLD = (
    "/* hlg:past_max_hold */ SELECT op.id, op.user_id, op.symbol, op.hl_coin, op.opened_at, u.api_key, u.email "
    "FROM open_positions op JOIN follower_users u ON u.id = op.user_id WHERE op.status = 'open' "
    "AND op.opened_at < NOW() - INTERVAL '%d hours' "
    "AND COALESCE(op.kind, 't1') <> 'hold' "
    "AND NOT EXISTS (SELECT 1 FROM signals s JOIN master_closes mc ON mc.master_trade_id = s.master_trade_id "
    "WHERE s.id = op.signal_id) "
    "AND NOT EXISTS (SELECT 1 FROM error_logs e WHERE e.error_type = 'GUARDIAN_T1_ROW_PAST_MAX_HOLD' "
    "AND e.created_at > NOW() - INTERVAL '24 hours' "
    "AND e.context::text LIKE '%%\"row\": \"' || op.id::text || '\"%%')" % MAX_HOLD_H)
# a hold has no time limit and no take profit: its stop is the only exit beside the leader's
SQL_HOLD_ROWS = ("/* hlg:hold_rows */ SELECT op.id, op.user_id, op.symbol, op.hl_coin, u.api_key, u.email "
                 "FROM open_positions op JOIN follower_users u ON u.id = op.user_id "
                 "WHERE op.status IN ('open', 'needs_recovery') AND op.kind = 'hold'")
SQL_ROW_OPEN = ("/* hlg:row_open */ UPDATE open_positions SET status = 'open', quantity = $2, "
                "entry_fill_price = COALESCE($3, entry_fill_price) WHERE id = $1 AND status = 'needs_recovery'")
SQL_ROW_STATUS = ("/* hlg:row_status */ UPDATE open_positions SET status = $2, last_fill_at = NOW() "
                  "WHERE id = $1 AND status = 'needs_recovery'")
# our own sale, counted before the in-flight token goes: the next seller reads close_fill_qty. An absolute value, so
# a retry never adds twice. A hint left by a CLOSE that sold nothing is cleared: this sale is not a TIME / LEADER exit
SQL_SOLD_BEFORE = "/* hlg:sold_before */ SELECT close_fill_qty FROM open_positions WHERE id = $1"
SQL_ROW_SOLD = ("/* hlg:row_sold */ UPDATE open_positions SET close_fill_qty = GREATEST(COALESCE(close_fill_qty, 0), "
                "$2), exit_hint = CASE WHEN COALESCE(close_fill_qty, 0) = 0 THEN NULL ELSE exit_hint END WHERE id = $1")
SQL_ROW_SL = ("/* hlg:row_sl */ UPDATE open_positions SET sl_order_id = $2 "
              "WHERE id = $1 AND status IN ('open', 'needs_recovery')")
SQL_ROW_TP = ("/* hlg:row_tp */ UPDATE open_positions SET tp_order_id = $2 "
              "WHERE id = $1 AND status IN ('open', 'needs_recovery')")
SQL_ROW_ENTRY = ("/* hlg:row_entry */ UPDATE open_positions SET entry_order_id = $2 "
                 "WHERE id = $1 AND status = 'needs_recovery' AND entry_order_id = 'pending-entry'")


SQL_ROW_SETTLED = ("/* hlg:row_settled */ UPDATE open_positions SET entry_order_id = $2, quantity = $3, "
                   "entry_fill_price = COALESCE($4, entry_fill_price) WHERE id = $1 AND status = 'needs_recovery' "
                   "AND entry_order_id IN ('pending-entry', 'unknown', 'unknown-after-exception')")
SQL_ROW_HANDOVER = ("/* hlg:row_handover */ UPDATE open_positions SET status = 'open', entry_order_id = $2, "
                    "quantity = $3, entry_fill_price = COALESCE($4, entry_fill_price) "
                    "WHERE id = $1 AND status = 'needs_recovery'")
SQL_ROW_NOT_ENTERED = ("/* hlg:row_not_entered */ UPDATE open_positions SET status = 'closed_manual', "
                       "entry_order_id = 'not-entered' WHERE id = $1 AND status = 'needs_recovery' "
                       "AND entry_order_id IN ('pending-entry', 'unknown', 'unknown-after-exception')")


def _takes(cls, name):
    """True when cls(...) accepts the keyword `name` (the installed SDK's Info / Exchange take timeout=)."""
    try:
        return name in inspect.signature(cls.__init__).parameters
    except (TypeError, ValueError):
        return False


class GuardianBudget(Exception):
    """The meter held a full-pass read past the pass budget (GUARDIAN_BUDGET)."""


class HLPositionGuardian:
    def __init__(self, db_pool):
        self.db_pool = db_pool
        self.base_url = constants.TESTNET_API_URL if USE_TESTNET else constants.MAINNET_API_URL
        self._pool = ThreadPoolExecutor(max_workers=POOL_WORKERS, thread_name_prefix='hl-guardian')
        self.info = None                 # built lazily on the first tick with work (40 weight)
        self._meta = None                # universe meta from meta_and_asset_ctxs (cached for Exchange(meta=))
        self._spot_meta = None           # fetched once per process, on the first mutation
        self._marks, self._szd = {}, {}  # coin -> markPx / szDecimals, refreshed per lane tick or pass
        self._ex = {}                    # user_id -> Exchange (mutations only)
        self._churn = {}                 # (user_id, coin, row_id) -> bracket_guard.ChurnGuard
        self._retired = {}               # user_id -> oids this process replaced (still service-owned)
        self._superseded = {}            # user_id -> [(coin, cloid, expires_ms)] SL attempts that may still land
        self._cloids = {}                # oid -> CloidParts, or None (HL answered: not one of ours)
        self._exit_owners = {}           # the same for filled orders (position_monitor.own_exit's cache)
        self._cloid_unread = set()       # oids whose lookup failed: asked again, after the never-asked ones
        self._backoff = FillsBackoff()   # row id -> wait after an unreadable fills read
        self._entry_backoff = FillsBackoff()     # row id -> wait while its entry orders stay unreadable
        self._entry_unread = {}                  # row id -> unreadable entry reads in a row
        self._flat = follower_guard.FlatTracker()
        self._alarmed = {}               # (user_id, coin, code) -> epoch of the last recorded alarm
        self._read_failures = {}         # user_id -> consecutive failed reads
        self._coin_unread = {}           # (user_id, coin) -> consecutive books with that rowed coin's size unreadable
        self._cannot_trade_until = {}    # user_id -> epoch
        self._clean_rows = set()         # closed row ids whose legs were verified gone
        self._next_open = 0              # round-robin resume index of the open-row users, in both kinds of tick
        self._next_other = 0             # and of everyone else (everyone ticks)
        self._tick_weight = 0            # metered reads of the running tick
        self._lane_started = {}          # user_id -> clock when a lane tick last started the user (QC round 2)
        self._marks_at = None            # epoch of the last successful meta_and_asset_ctxs
        self._marks_failures = {}        # 'lane' | 'pass' -> consecutive failed meta_and_asset_ctxs (voice-5)
        self._lane_defer = None          # during a lane tick's first phase: user_id -> coins awaiting CONFIRM_FLAT
        self._lane_books = {}            # during its second phase: user_id -> the book re-read after the shared sleep
        self._sells = set()              # running sale tasks (a cancelled caller must not lose them)
        self._watches = set()            # running stuck-send watchers of stops
        self._blind_rejected = set()     # blind-stop cloids HL rejected: final, never asked again
        self._sent_expiry = {}           # cloid -> expires_at_ms of what this process sent
        self._started = None             # epoch of run()
        self._sending = {}               # cloid -> send task still in its thread: never absent meanwhile
        self._just_entered = None        # during a tick: user_id -> when to look again (only their entry's window)
        self._pass_stats = None          # counters of the running full pass (the GUARDIAN_PASS heartbeat, voice-15)
        self._last_weight_log = None

    # ------------------------------------------------------------------ clocks (tests override)
    def _clock(self):
        return time.monotonic()

    def _epoch(self):
        return time.time()

    async def _sleep(self, seconds):
        await asyncio.sleep(seconds)

    # ------------------------------------------------------------------ loops
    def _expiry_of(self, cloid):
        """The expiry resolve() judges absence against: what was sent, else (another process's) start + 20 s.
        None (never absent) while the send is still running: its expiry is not set yet."""
        if cloid in self._sending:
            return None
        if cloid in self._sent_expiry:
            return self._sent_expiry[cloid]
        return 0 if self._started is None else int((self._started + UNSENT_EXPIRY_S) * 1000)

    async def run(self):
        self._started = self._epoch()
        await self._sleep(START_DELAY_S)
        logger.info('🛡️ HL POSITION GUARDIAN STARTED mode=%s lane=%ds pass=%ds',
                    follower_guard.guardian_mode(MODES), LANE_S, PASS_S)
        await asyncio.gather(self._lane_loop(), self._pass_loop())

    async def _lane_loop(self):
        """A1: the recovery lane is its own task; it ticks every LANE_S whatever the full pass or the meter do."""
        while True:
            t0 = self._clock()
            try:
                await asyncio.wait_for(self._lane_tick(follower_guard.guardian_mode(MODES)), timeout=LANE_STALL_S)
            except asyncio.TimeoutError:
                await self._alarm(None, '*', 'GUARDIAN_LANE_STALL', 'critical', stall_s=LANE_STALL_S)
            except Exception as e:
                await self._alarm(None, '*', 'GUARDIAN_EXCEPTION', 'critical', where='lane', error=repr(e)[:200])
            self._log_weight_every(WEIGHT_LOG_S)
            await self._sleep(max(1.0, LANE_S - (self._clock() - t0)))

    async def _lane_tick(self, mode):
        await self._report_hold_mode(mode)
        await self._retry_sold()
        await self._recovery_lane(mode)
        await self._report_expired_tokens()
        await self._report_past_max_hold()

    async def _report_hold_mode(self, mode):
        """Without enforce nothing re-places a hold's stop: said once an hour per user. Never raises."""
        if mode == 'enforce':
            return
        try:
            for row in await self._fetch(SQL_HOLD_ROWS):
                await self._alarm(row, self._coin(row), 'HOLD_ROW_NOT_ENFORCED', 'critical', row=row['id'], mode=mode,
                                  handling='GUARDIAN_MODE is not enforce: a lost stop of this hold is not re-placed')
        except Exception as e:
            logger.warning('GUARDIAN hold rows unreadable: %r', e)

    async def _report_past_max_hold(self):
        for row in await self._fetch(SQL_PAST_MAX_HOLD):
            await self._alarm(row, self._coin(row), 'GUARDIAN_T1_ROW_PAST_MAX_HOLD', 'critical', row=row['id'],
                              opened_at=row['opened_at'],
                              handling='past the 168 h time exit and no CLOSE from the master: close it by hand if '
                                       'the master no longer holds the trade')

    async def _report_expired_tokens(self):
        """A6: follower_guard records a token that aged out while its execute_trade was still running; every lane
        tick reports each one as a critical INFLIGHT_TOKEN_EXPIRED (error_logs ALARM_INFLIGHT_TOKEN_EXPIRED)."""
        for event in follower_guard.drain_expired():
            logger.critical('INFLIGHT_TOKEN_EXPIRED %s', event)
            await log_error_to_db(self.db_pool, 'system', 'ALARM_INFLIGHT_TOKEN_EXPIRED',
                                  'execute_trade outlived its in-flight token', {k: str(v) for k, v in event.items()})
            await notify_admin(title='INFLIGHT_TOKEN_EXPIRED (HL)',
                               details={'User ID': event.get('user_id'), 'Token': event.get('token'),
                                        'Age s': event.get('age_s')}, level='error')

    def _log_weight_every(self, period):
        now = self._clock()
        if self._last_weight_log is None or now - self._last_weight_log >= period:
            self._last_weight_log = now
            total, guardian, by_source = hl_rate.window()
            logger.info('HL_WEIGHT total=%d guardian=%d ceiling=%d guardian_cap=%d by_source=%s',
                        total, guardian, hl_rate.CEILING, hl_rate.GUARDIAN_PER_MIN, by_source)

    # ------------------------------------------------------------------ database
    async def _fetch(self, sql, *args):
        async with self.db_pool.acquire() as conn:
            return [dict(r) for r in await conn.fetch(sql, *args)]

    async def _fetchval(self, sql, *args):
        async with self.db_pool.acquire() as conn:
            return await conn.fetchval(sql, *args)

    async def _write(self, sql, *args):
        async with self.db_pool.acquire() as conn:
            return await conn.execute(sql, *args)

    async def _busy(self, user_id, since=None, coin=None, jobs=True):
        """I12: an in-process token, or a delivery acknowledged within 180 s (DB clock). For needs_recovery rows
        `since` is the rows' latest opened_at: only deliveries acknowledged after the row count. A CLOSE job counts
        for the coin of its row only (coin=None: any); jobs=False leaves jobs out (the per-user checks)."""
        if follower_guard.is_inflight(user_id):
            return True
        if jobs and await self._close_busy(user_id, coin):
            return True
        return bool(await self._fetchval(SQL_BUSY, user_id, since))

    async def _close_busy(self, user_id, coin=None):
        """T1 CLOSE: SQL_CLOSE_BUSY. A failed read is NOT busy (no close_jobs table means no close job, and a
        permanently busy user would switch the guardian off for them); it is logged."""
        try:
            return bool(await self._fetchval(SQL_CLOSE_BUSY, user_id, coin))
        except Exception as e:
            logger.warning('close_jobs busy read failed for user %s: %r', user_id, e)
            return False

    async def _close_waiting(self, row):
        """The row has a CLOSE job still to run (a busy one was already yielded to). A failed read may hide one: no
        close and no TP this round (the SL is still placed), with a critical alarm."""
        if row is None:
            return False
        try:
            return bool(await self._fetchval(SQL_CLOSE_WAITING, row['id']))
        except Exception as e:
            await self._alarm(None, '*', 'CLOSE_JOBS_UNREADABLE', 'critical', row=row['id'], error=repr(e)[:200],
                              handling='no close and no take profit until it can be read; stops are still placed')
            return True

    async def _no_close_while_waiting(self, user, coin, row):
        await self._alarm(user, coin, 'CLOSE_JOB_WAITING_NO_STOP', 'critical', row=row['id'],
                          handling='a CLOSE job is waiting and the guardian may not close beside it; place a stop '
                                   'or close by hand')

    async def _yield(self, user, coin='*'):
        await self._alarm(user, coin, 'GUARDIAN_YIELD_INFLIGHT', 'info')

    async def _signal_window_left(self):
        left = await self._fetchval(SQL_SIGNAL_LEFT)
        return 0.0 if left is None else min(max(float(left), 0.0), SIGNAL_WINDOW_S)

    # ------------------------------------------------------------------ Hyperliquid I/O
    async def _call(self, fn, *args, **kwargs):
        return await asyncio.get_running_loop().run_in_executor(self._pool, functools.partial(fn, *args, **kwargs))

    async def _get(self, weight, fn, *args, lane=False, deadline=None):
        """One read. Lane reads only charge (A1); full-pass reads wait on the meter until the pass deadline."""
        if lane:
            hl_rate.charge(weight, GUARDIAN)
        else:
            wait = PASS_S if deadline is None else max(0.0, deadline - self._clock())
            if not await hl_rate.acquire_background(weight, GUARDIAN, max_wait_s=wait):
                raise GuardianBudget()
            self._tick_weight += weight
        return await self._call(fn, *args)

    async def _ensure_info(self, lane, deadline=None):
        """The guardian's own Info, built once (40 weight: the SDK constructor fetches spot_meta + meta)."""
        if self.info is None:
            if lane:
                hl_rate.charge(hl_rate.W_CTOR_UNCACHED, GUARDIAN)
            else:
                wait = PASS_S if deadline is None else max(0.0, deadline - self._clock())
                if not await hl_rate.acquire_background(hl_rate.W_CTOR_UNCACHED, GUARDIAN, max_wait_s=wait):
                    raise GuardianBudget()
            if self.info is None:
                kw = {'timeout': HL_TIMEOUT_S} if _takes(Info, 'timeout') else {}
                self.info = await self._call(Info, self.base_url, True, **kw)
        return self.info

    async def _refresh_marks(self, lane, deadline=None):
        """meta_and_asset_ctxs once per lane tick with work or per pass: markPx, szDecimals, cached meta."""
        info = await self._ensure_info(lane, deadline)
        meta, ctxs = await self._get(hl_rate.W_META_AND_ASSET_CTXS, info.meta_and_asset_ctxs, lane=lane,
                                     deadline=deadline)
        marks, szd = {}, {}
        for asset, ctx in zip(meta.get('universe') or [], ctxs or []):
            name = asset.get('name')
            szd[name] = int(asset.get('szDecimals', 2))
            try:
                px = float(ctx.get('markPx'))
            except (TypeError, ValueError):
                continue
            if px > 0:
                marks[name] = px
        self._meta, self._marks, self._szd = meta, marks, szd
        self._marks_at = self._epoch()

    def _marks_fresh(self):
        return self._marks_at is not None and self._epoch() - self._marks_at <= MARKS_FRESH_S

    async def _marks_or_cached(self, where, lane, deadline=None, pending=None):
        """meta_and_asset_ctxs for a lane tick / pass. A failure counts toward GUARDIAN_BLIND (QC voice-5: the
        per-user streak never sees it) and falls back to the cached marks when there are any (QC money-followers-4).
        True when the caller may go on reading."""
        try:
            await self._refresh_marks(lane=lane, deadline=deadline)
        except GuardianBudget:
            raise
        except Exception as e:
            n = self._marks_failures[where] = self._marks_failures.get(where, 0) + 1
            await self._alarm(None, '*', 'GUARDIAN_READ_FAILED', 'warning', where=where + '_marks',
                              error=repr(e)[:200])
            if n >= BLIND_AFTER:
                ctx = {'needs_recovery_rows': pending} if pending is not None else {}
                await self._alarm(None, '*', 'GUARDIAN_BLIND', 'critical', where=where + '_marks', failures=n, **ctx)
            return self.info is not None and self._meta is not None
        self._marks_failures[where] = 0
        return True

    async def _read_book(self, user, wallet, lane, deadline=None):
        """I1: orders FIRST, position SECOND. (raw_orders, state), or None after GUARDIAN_READ_FAILED (a read
        raised) or GUARDIAN_READ_UNKNOWN (an unrecognised shape, CA-B8-4); both count toward GUARDIAN_BLIND."""
        uid = user['user_id']
        try:
            raw = await self._get(hl_rate.W_FRONTEND_OPEN_ORDERS, self.info.frontend_open_orders, wallet,
                                  lane=lane, deadline=deadline)
            state = await self._get(hl_rate.W_USER_STATE, self.info.user_state, wallet, lane=lane, deadline=deadline)
        except GuardianBudget:
            raise
        except Exception as e:
            if not lane:
                self._count('read_failures')
            return await self._read_failed(user, 'GUARDIAN_READ_FAILED', error=repr(e)[:200])
        if not self._book_recognised(raw, state):
            if not lane:
                self._count('read_failures')
            return await self._read_failed(user, 'GUARDIAN_READ_UNKNOWN', where='book')
        self._read_failures[uid] = 0
        if not lane:
            self._count('books')
        return raw, state

    async def _count_unread(self, user, coin, pos, active):
        """A coin with a row whose size stays unreadable while the rest of the book reads (which resets the user's
        count): BLIND_AFTER books in a row -> GUARDIAN_BLIND naming it. A readable size, or no row, forgets it."""
        key = (user['user_id'], coin)
        if pos is not bg.UNKNOWN or not active:
            self._coin_unread.pop(key, None)
            return
        failures = self._coin_unread[key] = self._coin_unread.get(key, 0) + 1
        if failures >= BLIND_AFTER:
            await self._alarm(user, coin, 'GUARDIAN_BLIND', 'critical', failures=failures,
                              handling='this coin\'s position size cannot be read: its stop is not checked; check '
                                       'the account')

    async def _read_failed(self, user, code, **ctx):
        """I1 (+ CA-B8-4): a read that raised (GUARDIAN_READ_FAILED) or answered with an unrecognised shape
        (GUARDIAN_READ_UNKNOWN) means no action for the user this round, and counts: BLIND_AFTER of them in a row
        (no recognised read in between) -> GUARDIAN_BLIND (critical). Returns None."""
        uid = user['user_id']
        failures = self._read_failures[uid] = self._read_failures.get(uid, 0) + 1
        await self._alarm(user, '*', code, 'warning', **ctx)
        if failures >= BLIND_AFTER:
            await self._alarm(user, '*', 'GUARDIAN_BLIND', 'critical', failures=failures)
        return None

    @classmethod
    def _book_recognised(cls, raw, state):
        """CA-B8-4: frontend_open_orders is a list of order dicts and user_state parses (assetPositions, a coin on
        every entry); anything else is UNKNOWN (I1: never act on it). An unreadable size makes only its coin
        UNKNOWN."""
        if not isinstance(raw, list) or not all(isinstance(o, dict) for o in raw):
            return False
        try:
            cls._live_coins(state)
        except (AttributeError, TypeError, ValueError):
            return False
        return True

    # ------------------------------------------------------------------ parsing / rounding
    @staticmethod
    def _coin(row):
        return row.get('hl_coin') or convert_symbol_to_hl(row.get('symbol') or '')

    @staticmethod
    def _pos(state, coin):
        try:
            szi = coin_szi(state, coin)
        except (TypeError, ValueError):
            return bg.UNKNOWN
        if szi == 0:
            return None
        return bg.Pos(1 if szi > 0 else -1, abs(szi), coin_entry_px(state, coin), None)   # HL: no position time

    @staticmethod
    def _legs(raw, coin):
        if not isinstance(raw, list):
            return bg.UNKNOWN
        return [bg.leg_from_hl(o) for o in raw if isinstance(o, dict) and o.get('coin') == coin]

    @staticmethod
    def _live_coins(state):
        """Coins with a position, or with a size nobody can read (their pair reads UNKNOWN and is alarmed)."""
        return {coin for coin, size in coin_entries(state) if size is None or size != 0}

    def _round_size(self, coin, size):
        """Identical to HostedTradingLoop.round_size (szDecimals from meta, default 2)."""
        return floor_to_lot(size, self._szd.get(coin, 2))

    @staticmethod
    def _round_price(price, sig_figs=5):
        """Identical to HostedTradingLoop.round_price (5 significant figures)."""
        if price == 0:
            return 0
        magnitude = math.floor(math.log10(abs(price)))
        factor = 10 ** (sig_figs - 1 - magnitude)
        return round(price * factor) / factor

    def _tick(self, coin):
        return bg.hl_tick(self._marks.get(coin), self._szd.get(coin, 2))

    def _lot(self, coin):
        return 10 ** -self._szd.get(coin, 2)

    # ------------------------------------------------------------------ credentials
    @staticmethod
    def _decrypt(encrypted):
        key = os.getenv('CREDENTIALS_ENCRYPTION_KEY')
        if not key or not encrypted:
            return None
        try:
            return Fernet(key.encode()).decrypt(encrypted.encode()).decode()
        except Exception:
            return None

    def _wallet(self, user):
        """Reads need only the wallet address: hl_wallet_address, else the key's own address (local, no request)."""
        if user.get('hl_wallet_address'):
            return user['hl_wallet_address']
        pk = self._decrypt(user.get('hl_private_key_encrypted'))
        return Account.from_key(pk).address if pk else None

    async def _can_trade(self, user, coin):
        uid = user['user_id']
        now = self._epoch()
        creds = (user.get('hl_private_key_encrypted'), user.get('hl_wallet_address'))
        seen = self.__dict__.setdefault('_seen_creds', {})
        if seen.get(uid, creds) != creds:        # renewed key or wallet: the old block says nothing about it
            self._cannot_trade_until.pop(uid, None)
        seen[uid] = creds
        if self._cannot_trade_until.get(uid, 0) > now:
            return False
        expires = row_ts(user.get('api_wallet_expires_at'))
        if expires is not None and expires < now:
            self._cannot_trade_until[uid] = now + CANNOT_TRADE_S
            await self._alarm(user, coin, 'GUARDIAN_CANNOT_TRADE', 'critical', error='API wallet expired')
            return False
        return True

    async def _note_mutation_error(self, user, coin, result):
        """An expired / deregistered API wallet ('User or API Wallet ... does not exist'): stop mutating for an hour
        (no retry storm). Only HL's API-wallet messages: an order of ours that 'has expired' says nothing about the
        key."""
        if any('api wallet' in part and ('does not exist' in part or 'expired' in part)
               for part in str(result).lower().split(' | ')):
            self._cannot_trade_until[user['user_id']] = self._epoch() + CANNOT_TRADE_S
            self._ex.pop(user['user_id'], None)          # rebuilt from the current (maybe renewed) key next time
            await self._alarm(user, coin, 'GUARDIAN_CANNOT_TRADE', 'critical', error=str(result)[:200])

    async def _exchange(self, user, coin, lane, deadline=None):
        """Mutations only: an Exchange with cached meta= / spot_meta= (no constructor request), cached per user."""
        uid = user['user_id']
        creds = (user.get('hl_private_key_encrypted'), user.get('hl_wallet_address'))
        built = self.__dict__.setdefault('_ex_creds', {})   # user_id -> the key and wallet its Exchange was built from
        if uid in self._ex and built.get(uid, creds) == creds:
            return self._ex[uid]
        self._ex.pop(uid, None)
        pk = self._decrypt(user.get('hl_private_key_encrypted'))
        if not pk:
            await self._alarm(user, coin, 'GUARDIAN_CANNOT_TRADE', 'critical', error='credentials unavailable')
            return None
        acct = Account.from_key(pk)
        wallet = user.get('hl_wallet_address') or acct.address
        kwargs = {}
        if wallet.lower() != acct.address.lower():
            kwargs['account_address'] = wallet
        if self._meta is not None and exchange_ctor_takes_meta(Exchange):
            if self._spot_meta is None:
                self._spot_meta = await self._get(hl_rate.W_SPOT_META, self.info.spot_meta, lane=lane,
                                                  deadline=deadline)
            kwargs.update(meta=self._meta, spot_meta=self._spot_meta)
        else:
            hl_rate.charge(hl_rate.W_CTOR_UNCACHED, GUARDIAN)
        if _takes(Exchange, 'timeout'):
            kwargs['timeout'] = HL_TIMEOUT_S
        ex = await self._call(Exchange, acct, self.base_url, **kwargs)
        self._ex[uid], built[uid] = ex, creds
        return ex

    # ------------------------------------------------------------------ alarms
    async def _alarm(self, user, coin, code, severity='warning', /, **ctx):
        """Positional-only head: ctx may carry keys such as 'code' (filter_actions / ChurnGuard contexts)."""
        uid = (user or {}).get('user_id')
        now = self._epoch()
        key = (uid, coin, code)
        fresh = now - self._alarmed.get(key, float('-inf')) >= ALARM_DEDUP_S
        level = {'critical': logging.CRITICAL, 'warning': logging.WARNING}.get(severity, logging.INFO)
        error_type = code if code.startswith('GUARDIAN_') else 'GUARDIAN_' + code
        logger.log(level, '%s sev=%s user=%s coin=%s ctx=%s', error_type, severity, uid, coin, ctx)   # CA-B8-6
        if not (fresh or code in EVENT_CODES):
            return
        if fresh:
            self._alarmed[key] = now
        details = {k: str(v)[:200] for k, v in ctx.items()}
        await log_error_to_db(self.db_pool, (user or {}).get('api_key') or 'system', error_type,
                              '%s (%s) coin=%s' % (code, severity, coin), dict(details, coin=coin, severity=severity))
        if (severity == 'critical' and fresh) or code in NOTIFY_CODES:
            await notify_admin(title='%s (HL)' % error_type,
                               details=dict({'User': (user or {}).get('email', 'system'), 'Coin': coin,
                                             'Severity': severity}, **details),
                               level='error' if severity == 'critical' else 'warning')

    # ------------------------------------------------------------------ row policy
    async def _select(self, user, wallet, coin, active, pos, lane, deadline=None):
        """follower_guard.select_row plus the R3-M6 evidence check. (row, code): 'ROW_AMBIGUOUS' is alarmed here;
        'SKIP' means a fills read failed (no action this tick)."""
        lot = self._lot(coin)
        row, code = select_row(active, pos, lot, self._flat.evidence)
        if row is not None and isinstance(pos, bg.Pos) and self._flat.pending_check(row['id']):
            new = await self._fills_show_new_entry(user, wallet, coin, row, lane, deadline)
            if new is None:
                return None, 'SKIP'
            self._flat.resolve(row['id'], new)
            if not new:
                await self._alarm(user, coin, 'FALSE_FLAT_CLEARED', 'warning', row=row['id'])
            row, code = select_row(active, pos, lot, self._flat.evidence)
        if code:
            await self._alarm(user, coin, code, 'critical', rows=[r['id'] for r in active])
        return row, code

    async def _fills_show_new_entry(self, user, wallet, coin, row, lane, deadline=None):
        """R3-M6 + A2 (HL: fills decide, entryPx is no fingerprint): True when an entry-side opening fill exists
        since FlatTracker.since_ms(row) = max(first confirmed flat - 60 s, row.opened_at); follower_guard ignores the
        row's own entry order. None on a read error (no action this tick)."""
        since = self._flat.since_ms(row)
        try:
            rows = await self._get(hl_rate.W_USER_FILLS, self.info.user_fills_by_time, wallet, since, lane=lane,
                                   deadline=deadline)
        except GuardianBudget:
            raise
        except Exception as e:
            await self._alarm(user, coin, 'GUARDIAN_READ_FAILED', 'warning', where='fills', error=repr(e)[:200])
            return None
        hl_rate.charge(hl_rate.extra_fill_weight(rows), GUARDIAN)
        return follower_guard.fills_show_new_entry(self._norm_fills(rows, coin), row_side(row), since,
                                                   row.get('entry_order_id'))

    @staticmethod
    def _norm_fills(rows, coin):
        """user_fills_by_time rows of `coin` as {side, ts_ms, opening, order_id, sz}."""
        fills = []
        for f in rows or ():
            if not isinstance(f, dict) or f.get('coin') != coin:
                continue
            direction = str(f.get('dir') or '')
            fills.append({'side': {'B': 'buy', 'A': 'sell'}.get(f.get('side')),
                          'ts_ms': int(f['time']) if f.get('time') is not None else None,
                          'opening': True if (direction.startswith('Open') or '>' in direction)
                          else (False if direction.startswith('Close') else None),
                          'order_id': str(f['oid']) if f.get('oid') is not None else None,
                          'sz': float(f.get('sz') or 0)})
        return fills

    async def _confirm_flat(self, user, wallet, coin, lane, deadline=None, since=None):
        """CONFIRM_FLAT: 5 s later re-read orders FIRST and position SECOND. (confirmed, legs, pos).
        Lane ticks (QC A1 bound): in the first phase the coin is only queued for the tick's one shared
        FLAT_CONFIRM_S sleep; in the second phase the book re-read after that sleep is the confirmation."""
        uid = user['user_id']
        if lane and self._lane_defer is not None:
            self._lane_defer.setdefault(uid, set()).add(coin)
            return False, None, None
        if lane and uid in self._lane_books:
            book = self._lane_books[uid]
        else:
            await self._sleep(bg.FLAT_CONFIRM_S)
            if await self._busy(uid, since=since, coin=coin):
                await self._yield(user, coin)
                return False, None, None
            book = await self._read_book(user, wallet, lane, deadline)
            if book is None:
                return False, None, None
        pos, legs = self._pos(book[1], coin), self._legs(book[0], coin)
        return (pos is None and legs is not bg.UNKNOWN), legs, pos

    # ------------------------------------------------------------------ ownership (parity 1.12)
    async def _own_legs(self, user, wallet, coin, pair, raw, lane, deadline=None):
        """{oid: row_id} of the resting triggers on `coin` that are ours by cloid: it names a row of `pair` and the
        leg matches the order's kind. Recorded ids are owned without this. Only an order this service could have
        placed (reduce-only trigger, not a whole-position one) is ever looked up. Anything unread is not ours."""
        rows = {r['id'] for r in pair}
        recorded = service_oids(pair)
        candidates = []
        for o in raw if isinstance(raw, list) else ():
            if not isinstance(o, dict) or o.get('coin') != coin:
                continue
            leg = bg.leg_from_hl(o)
            want = (hl_orders.Leg.SL if leg.kind == bg.STOP_MARKET else
                    hl_orders.Leg.TP if leg.kind in bg.TP_KINDS else None)
            if (want is not None and leg.reduce_only and not leg.close_position and real_oid(leg.oid) is not None
                    and leg.oid not in recorded):
                candidates.append((leg.oid, want, o.get('cloid')))
        candidates.sort(key=lambda c: c[0] in self._cloid_unread)
        ours, unread, budget = {}, [], CLOID_LOOKUPS
        for oid, want, cloid in candidates:
            if cloid:
                parts = hl_orders.parse_cloid(cloid)
            elif oid in self._cloids:
                parts = self._cloids[oid]
            elif budget:
                budget -= 1
                parts = await self._lookup_cloid(wallet, oid, lane, deadline)
            else:
                parts = _UNREAD
            if parts is _UNREAD:
                unread.append(oid)
            elif parts is not None and parts.position_id in rows and parts.leg == want:
                ours[oid] = parts.position_id
        if unread:
            await self._alarm(user, coin, 'LEG_OWNER_UNKNOWN', 'warning', oids=unread,
                              handling='not proven ours: left alone')
        # ownership by cloid never changes: these join the owned set of every later plan
        self._retired.setdefault(user['user_id'], set()).update(ours)
        return ours

    async def _lookup_cloid(self, wallet, oid, lane, deadline=None):
        """The cloid parts of one order by orderStatus (None = not one of ours), cached; _UNREAD when HL does not
        answer with that order."""
        try:
            reply = await self._get(hl_orders.W_ORDER_STATUS, self.info.query_order_by_oid, wallet, int(oid),
                                    lane=lane, deadline=deadline)
            order = reply['order']['order']
            if reply['status'] != 'order' or str(order['oid']) != oid:
                raise ValueError('unexpected orderStatus reply')
        except GuardianBudget:
            raise
        except Exception as e:
            logger.warning('orderStatus of oid %s unreadable: %r', oid, e)
            self._cloid_unread.add(oid)
            return _UNREAD
        if len(self._cloids) >= CLOID_CACHE_MAX:
            self._cloids.clear()
            self._cloid_unread.clear()
        self._cloid_unread.discard(oid)
        parts = self._cloids[oid] = hl_orders.parse_cloid(order.get('cloid'))
        return parts

    def _entry_unknown(self, row):
        """True while no real entry order id is on the row and its cloids can tell: 'pending-entry', or a live
        build's 'unknown' marker on a row that carries entry_cloids."""
        entry = row.get('entry_order_id')
        return entry == PENDING_ENTRY_ID or (entry in UNKNOWN_ENTRY_IDS and bool(row.get('entry_cloids')))

    async def _resolve_entries(self, wallet, row):
        """The three entry cloids resolved, or None while backing off after unreadable rounds (the first
        ENTRY_UNREAD_FREE rounds never wait)."""
        rid = row['id']
        if self._entry_backoff.waiting(rid, self._clock()):
            return None
        expires_ms = int((row_ts(row['opened_at']) + ENTRY_EXPIRY_BOUND_S) * 1000)
        found = []
        for seq in range(1, ENTRY_MAX_ATTEMPTS + 1):
            found.append(await self._call(hl_orders.resolve, self.info, wallet,
                                          hl_orders.make_cloid(hl_orders.Leg.ENTRY, row['id'], seq), expires_ms,
                                          clock=self._epoch, sleep=order_utils._thread_sleep, source=GUARDIAN))
        if self._entry_verdicts(found)[1]:
            self._entry_unread[rid] = self._entry_unread.get(rid, 0) + 1
            if self._entry_unread[rid] >= ENTRY_UNREAD_FREE:
                self._entry_backoff.failed(rid, self._clock())
        else:
            self._entry_unread.pop(rid, None)
            self._entry_backoff.ok(rid)
        return found

    @staticmethod
    def _entry_verdicts(found):
        """(the entry orders that filled, the ones HL cannot yet answer for)."""
        filled = [r for r in found if r.state == hl_orders.State.KNOWN and r.filled_sz > 0]
        unread = [r for r in found if (r.state == hl_orders.State.UNKNOWN and not r.unknown_oid)
                  or (r.state == hl_orders.State.KNOWN and r.status == 'open')]
        return filled, unread

    async def _settle_pending(self, user, wallet, coin, row, pos):
        """A row without an entry order id and with a live position, judged by its own entry cloids (status AND
        filled size). ('proven', size): exactly one filled, so it is ours whatever else the account holds; the row
        now carries its oid, filled size and price. `size` is that filled size (the customer's sales are never
        taken off it; _remaining and _clip limit what is protected), 0 once the position went through zero. 'fills': a row from before cloids, judge by the fills (_prove_entry).
        None: nothing more to do this round (too young to call, ended as not-entered, handed to the monitor, or
        unproven and alarmed). Only a fill is judged before 180 s: a send is only retried after a rejection, so an
        attempt HL does not know yet cannot follow one that filled."""
        opened = row_ts(row['opened_at'])
        found = await self._resolve_entries(wallet, row)
        if found is None:
            return None                                       # backing off: alarmed when it was read
        filled, unread = self._entry_verdicts(found)
        if len(filled) > 1:
            return await self._unproven(user, coin, row, pos, why='more than one entry order filled',
                                        oids=[r.oid for r in filled])
        young = self._epoch() - opened < ENTRY_PROOF_S
        if not filled and young:
            return None
        if unread or (not filled and any(r.state == hl_orders.State.UNKNOWN for r in found)):
            return await self._unproven(user, coin, row, pos, why='an entry order is unreadable')
        if filled:
            oid, size = str(filled[0].oid), filled[0].filled_sz
            fills = await self._row_fills(user, wallet, coin, row, 'entry_proof')
            if fills is None:
                return None
            first = first_fill_ms(fills, [oid])
            over = first is not None and zero_crossing_ms(fills, coin, row['side'], size, first) is not None
            if first is None or (not over and pos.side != row_side(row)):
                return await self._unproven(user, coin, row, pos, why='our fill does not account for the position',
                                            oids=[oid])
            await self._write(SQL_ROW_SETTLED, row['id'], oid, size, filled[0].avg_px)
            row.update(entry_order_id=oid, quantity=size, _keep_qty=size,
                       entry_fill_price=filled[0].avg_px or row.get('entry_fill_price'))
            return 'proven', 0.0 if over else size
        # nothing filled. An order HL knows by our cloid shows this build wrote the row; otherwise its marker must.
        if not row.get('entry_cloids') and all(r.state == hl_orders.State.ABSENT for r in found):
            return 'fills'
        await self._write(SQL_ROW_NOT_ENTERED, row['id'])
        await self._alarm(user, coin, 'ROW_NOT_ENTERED', 'warning', row=row['id'], qty=pos.qty,
                          handling='our entry never filled: the live position is not ours and is left alone')
        return None

    async def _unproven(self, user, coin, row, pos, **ctx):
        await self._alarm(user, coin, 'ROW_ENTRY_UNPROVEN', 'critical', row=row['id'], qty=pos.qty,
                          handling='not closed or bracketed; check the account', **ctx)

    async def _entry_fills(self, user, wallet, coin, row):
        """The coin's fills from a little before the row's opened_at, or None on a read error."""
        if self._backoff.waiting(row['id'], self._clock()):
            return None
        since = int((row_ts(row['opened_at']) - ENTRY_PROOF_PAD_S) * 1000)
        try:
            rows = await self._get(hl_rate.W_USER_FILLS, self.info.user_fills_by_time, wallet, since, lane=True)
        except Exception as e:
            self._backoff.failed(row['id'], self._clock())
            await self._alarm(user, coin, 'GUARDIAN_READ_FAILED', 'warning', where='entry_proof', error=repr(e)[:200])
            return None
        hl_rate.charge(hl_rate.extra_fill_weight(rows), GUARDIAN)
        return self._norm_fills(rows, coin)

    async def _row_fills(self, user, wallet, coin, row, where):
        """The row's fills window (position_monitor.fetch_fills), or None: unreadable, too long, or backing off
        after that (so one account cannot use up the meter)."""
        if self._backoff.waiting(row['id'], self._clock()):
            return None
        try:
            fills = await self._call(fetch_fills, self.info, wallet, fills_window_start(row), GUARDIAN)
        except Exception as e:
            self._backoff.failed(row['id'], self._clock())
            await self._alarm(user, coin, 'GUARDIAN_READ_FAILED', 'warning', where=where, error=repr(e)[:200])
            return None
        self._backoff.ok(row['id'])
        return fills

    # ------------------------------------------------------------------ the entry's outcome (M6: billing)
    async def _entry_outcome(self, user, wallet, coin, row):
        """What the row's entry did: ('filled', oid, size, price), ('none',), or None while that cannot be read."""
        entry = str(row.get('entry_order_id') or '')
        if entry.isdigit():
            fills = await self._row_fills(user, wallet, coin, row, 'entry_outcome')
            if fills is None:
                return None
            try:
                found = entry_average(fills, coin, row['side'], [entry])
            except ValueError:
                return None
            return ('filled', entry) + found if found else ('none',)
        if self._entry_unknown(row) and row.get('entry_cloids'):
            found = await self._resolve_entries(wallet, row)
            if found is None:
                return None
            row['_entries'] = found
            filled, unread = self._entry_verdicts(found)
            if unread or len(filled) > 1:
                return None
            if filled:
                return 'filled', str(filled[0].oid), filled[0].filled_sz, filled[0].avg_px
        return ('none',)          # a row from before cloids without a real id: as before

    @staticmethod
    def _never_entered(found):
        """Every entry cloid proven absent, or terminal with zero fills. 'unknownOid' alone is not proof."""
        return bool(found) and all(
            r.state == hl_orders.State.ABSENT
            or (r.state == hl_orders.State.KNOWN and r.status != 'open' and not r.filled_sz) for r in found)

    async def _entry_unreadable(self, user, coin, row):
        await self._alarm(user, coin, 'ROW_ENTRY_UNREADABLE', 'critical', row=row['id'],
                          handling='the row is kept until the entry can be read; check the account')

    async def _hand_over(self, user, coin, row, outcome):
        """A filled entry is never ended here: the row goes 'open' with its entry order, size and price, so
        position_monitor records and bills it once."""
        _, oid, size, price = outcome
        await self._write(SQL_ROW_HANDOVER, row['id'], oid, size, price)
        await self._alarm(user, coin, 'ROW_HANDED_TO_MONITOR', 'info', row=row['id'], qty=size)

    async def _end_flat_row(self, user, wallet, coin, row, since=None, **ctx):
        """A needs_recovery row confirmed flat: filled -> handed to the monitor; never filled -> 'closed_manual';
        unreadable -> kept."""
        outcome = await self._entry_outcome(user, wallet, coin, row)
        if outcome is None:
            return await self._entry_unreadable(user, coin, row)
        if await self._busy(user['user_id'], since=since, coin=coin):
            return await self._yield(user, coin)
        if outcome[0] == 'filled':
            return await self._hand_over(user, coin, row, outcome)
        if is_hold(row) and self._never_entered(row.get('_entries')):
            # the marker lets the same leader trade be offered again; without it the row blocks every re-offer
            await self._write(SQL_ROW_NOT_ENTERED, row['id'])
        else:
            await self._write(SQL_ROW_STATUS, row['id'], 'closed_manual')
        await self._alarm(user, coin, 'ROW_CLOSED_MANUAL', 'info', row=row['id'], **ctx)

    # ------------------------------------------------------------------ our share (parity 1.13)
    @staticmethod
    def _rec(row):
        """The levels the row's bracket is planned from. A hold has a stop and no take profit."""
        if not is_hold(row):
            return rec_from_row(row, 'mark', bg.TP_TRIGGER_LIMIT)
        side = row_side(row)
        try:
            sl = float(row['target_sl'])
        except (KeyError, TypeError, ValueError):
            return None
        if not (side and math.isfinite(sl) and sl > 0):
            return None
        sl_oid = real_oid(row.get('sl_order_id'))
        return bg.Rec(side, sl, None, 'mark', bg.TP_TRIGGER_LIMIT, status='active', sl_oid=sl_oid,
                      sl_oid_trusted=sl_oid is not None, tp_oid=real_oid(row.get('tp_order_id')),
                      created_ts=row_ts(row.get('opened_at')))

    @staticmethod
    def _leg_keys(row):
        return ('sl_order_id',) if is_hold(row) else ('sl_order_id', 'tp_order_id')

    def _fill_possible(self, row, pos, legs, coin):
        """False only when nothing of ours can have traded: both recorded legs rest untouched, no CLOSE filled and
        the live size is the row's."""
        qty, lot = float(row.get('quantity') or 0), self._lot(coin)
        if float(row.get('close_fill_qty') or 0) > 0 or abs(pos.qty - qty) > lot / 2:
            return True
        full = {l.oid for l in legs if l.qty is not None and l.qty >= qty - lot / 2}
        return not all(real_oid(row.get(k)) in full for k in self._leg_keys(row))

    def _legs_rest_full(self, row, legs, coin):
        """Both recorded legs (a hold: its stop) rest at the row's full size: nothing of ours has traded through them."""
        qty, lot = float(row.get('quantity') or 0), self._lot(coin)
        full = {l.oid for l in legs if l.qty is not None and l.qty >= qty - lot / 2}
        return all(real_oid(row.get(k)) in full for k in self._leg_keys(row))

    async def _remaining(self, user, wallet, coin, row, pos, legs):
        """(remainder of our share, proven closed, proven). proven False = the fills could not be read or judged and
        nothing else shows that none of ours filled: at most a reduce-only SL may be placed (_sl_only). A live size
        within the remainder is NOT such a proof: it may be the customer's."""
        qty = float(row.get('quantity') or 0)
        if not self._fill_possible(row, pos, legs, coin):
            return qty, 0.0, True
        recorded = closed = float(row.get('close_fill_qty') or 0)
        own, fills = None, await self._row_fills(user, wallet, coin, row, 'own_exit')
        if fills is not None:
            try:
                anchor = first_fill_ms(fills, [str(row.get('entry_order_id') or '')])     # a real fill of ours
                view, fills, over = await self._call(share_view, self.info, wallet, coin, row, fills, anchor,
                                                     GUARDIAN)
                qty = row['quantity'] = view['quantity']
                if over:                              # decides alone: what is there now is theirs
                    return 0.0, max(closed, qty), True
                own = await self._call(own_exit, self.info, wallet, coin, row, fills, self._exit_owners, GUARDIAN)
                if not own.unread:
                    closed = max(closed + own.legs, own.evidence.quantity if own.evidence else 0.0)
            except Exception as e:
                own = None
                self._backoff.failed(row['id'], self._clock())
                await self._alarm(user, coin, 'GUARDIAN_READ_FAILED', 'warning', where='own_exit', error=repr(e)[:200])
        if own is not None and own.gave_up:
            await self._alarm(user, coin, 'EXIT_UNIDENTIFIED', 'critical', row=row['id'], oids=list(own.gave_up)[:5],
                              handling='Hyperliquid knows no order for these exit fills: counted as not ours')
        judged = own is not None and not own.unread
        left = round(max(0.0, qty - closed), self._szd.get(coin, 2))
        left = left if left >= self._lot(coin) / 2 else 0.0
        if judged:
            return left, closed, True
        if own is not None:
            await self._alarm(user, coin, 'GUARDIAN_READ_FAILED', 'warning', where='own_exit',
                              error='an exit fill could not be identified')
        return left, closed, recorded == 0 and self._legs_rest_full(row, legs, coin)

    async def _sl_only(self, user, wallet, coin, row, pos, legs, left, ours, *, dry, lane, since=None,
                       deadline=None):
        """Fills unreadable and no proof: a reduce-only stop for at most the row's remainder, nothing else. No
        close, no TP, no cancel: the position may be partly or wholly the customer's. The stop is not recorded on the
        row (it is ours by its cloid): a recorded one would pass for the proof that nothing of ours has filled."""
        rec = self._rec(row)
        if rec is None:
            return await self._alarm(user, coin, 'ROW_LEVELS_INVALID', 'critical', row=row['id'])
        uid, lot = user['user_id'], self._lot(coin)
        size = self._round_size(coin, min(pos.qty, left))
        exit_side = 'sell' if pos.side > 0 else 'buy'
        owned = (service_oids([row]) | self._retired.get(uid, set())
                 | {oid for oid, row_id in ours.items() if row_id == row['id']})
        covered = sum(size if l.qty is None else l.qty for l in legs
                      if l.oid in owned and l.side == exit_side and l.kind in bg.SL_KINDS and l.reduce_only)
        missing = round(size - covered, self._szd.get(coin, 2))
        if missing < lot / 2:
            return
        if dry:
            await self._shadow_sl_missing(user, coin, row, missing, ['missing' if covered <= 0 else 'short'])
        mark = self._marks.get(coin) if self._marks_fresh() else None
        if not mark:                                 # an old price cannot say whether the stop would fill at once
            return await self._alarm(user, coin, 'SL_UNPROVEN_NO_PRICE', 'critical', row=row['id'], level=rec.sl,
                                     handling='fills and price are unreadable: nothing sent, tried again next round')
        if (float(mark) - rec.sl) * pos.side <= 0:   # it would fill at once, on units not proven ours
            return await self._alarm(user, coin, 'SL_UNPROVEN_PAST_PRICE', 'critical', row=row['id'], level=rec.sl,
                                     mark=mark, handling='price is past the stop and the fills are unreadable: '
                                                         'nothing sent; check the account')
        if dry:
            return await self._alarm(user, coin, 'GUARDIAN_WOULD_PLACE_SL', 'info', code='FILLS_UNREADABLE',
                                     level=rec.sl, qty=missing)
        if await self._busy(uid, since=since, coin=coin):
            return await self._yield(user, coin)
        # One blind stop per row (it may be filling on the customer's units): its cloid is fixed, so any
        # process asks HL what became of it. Proven absent: place it. Resting: covered. Anything else: nothing.
        # One HL REJECTED never existed: the next fixed cloid takes its place, BLIND_SL_TRIES in all.
        for seq in range(BLIND_SL_SEQ, BLIND_SL_SEQ + BLIND_SL_TRIES):
            cloid = hl_orders.make_cloid(hl_orders.Leg.SL, row['id'], seq)
            if cloid in self._blind_rejected:
                continue
            # a round may follow the send at once: absent only once that send has expired
            found = await self._call(hl_orders.resolve, self.info, wallet, cloid, self._expiry_of(cloid),
                                     clock=self._epoch, sleep=order_utils._thread_sleep, source=GUARDIAN)
            # the status is HL's own answer (no answer has none): the unreadable fills do not make it unknown
            if not (str(found.status or '').lower().endswith('rejected') and not found.filled_sz):
                break
            self._blind_rejected.add(cloid)
        else:
            return await self._alarm(user, coin, 'SL_UNPROVEN_LIMIT', 'critical', row=row['id'], level=rec.sl,
                                     handling='every stop for this row was rejected: place it by hand')
        if found.status == 'open' or found.unknown_oid:     # resting, or sent too recently to call absent
            return
        if found.state != hl_orders.State.ABSENT:
            return await self._alarm(user, coin, 'SL_UNPROVEN_LIMIT', 'critical', row=row['id'], oid=found.oid,
                                     status=found.status, level=rec.sl,
                                     handling='fills unreadable and the one stop placed for this row is filled, '
                                              'cancelled or unreadable: no other is sent; check the account')
        if not await self._can_trade(user, coin):
            return
        ex = await self._exchange(user, coin, lane, deadline)
        if ex is None:
            return
        churn = self._churn.setdefault((uid, coin, row['id']), bg.ChurnGuard())
        action = bg.Action('PLACE_SL', 'FILLS_UNREADABLE', level=rec.sl, qty=missing)
        placed = await self._place_sl(user, ex, coin, row, bg.Pos(pos.side, size), action, churn, since,
                                      wallet=wallet, record=False, cloid=cloid)
        if placed == SL_YIELDED:
            return await self._yield(user, coin)
        if placed == SL_FLAT:
            return
        if placed == SL_UNKNOWN:
            await self._alarm(user, coin, 'SL_PLACE_UNKNOWN', 'critical', level=rec.sl, qty=missing)
        elif not placed:
            await self._alarm(user, coin, 'SL_PLACE_FAILED', 'critical', level=rec.sl, qty=missing,
                              handling='not closed while the fills are unreadable: place the stop by hand')

    def _stop_state(self, pos, rec, legs, coin):
        """'missing' (no exit stop at all), 'moved' (none at the row's level) or 'short' (too small there)."""
        exit_side = 'sell' if pos.side > 0 else 'buy'
        stops = [l for l in legs
                 if l.side == exit_side and l.kind in bg.SL_KINDS and (l.reduce_only or l.close_position)]
        if not stops:
            return 'missing'
        return 'short' if any(self._at_level(l, rec.sl, coin) for l in stops) else 'moved'

    async def _side_gone(self, wallet, coin, pos):
        """Right before a placement: True = nothing on our side of `coin`, False = still there, None = unreadable.
        Charge-only, like the mutation it precedes: the meter never holds a stop back."""
        try:
            hl_rate.charge(hl_rate.W_USER_STATE, GUARDIAN)
            state = await self._call(self.info.user_state, wallet)
        except Exception as e:
            logger.warning('GUARDIAN position re-read for %s failed: %r', coin, e)
            return None
        live = self._pos(state, coin)
        if live is bg.UNKNOWN:
            return None
        return live is None or live.side != pos.side

    async def _shadow_sl_missing(self, user, coin, row, qty, codes, wanted=None):
        """QC voice-1 + parity 2.2: without enforce, a stop that is missing, short or moved must not be quiet."""
        await self._alarm(user, coin, 'GUARDIAN_SHADOW_SL_MISSING', 'critical', qty=qty,
                          row=row['id'] if row is not None else None, codes=codes, wanted=wanted,
                          handling='GUARDIAN_MODE is not enforce: nothing re-places this SL - '
                                   'place it on Hyperliquid now')

    def _clip(self, coin, row, pos, left, closed):
        """The position this service may protect or close: at most our remainder. Marks the row when the rest of the
        coin is the customer's (_beyond), and keeps the recorded size once exits are proven (_keep_qty)."""
        if closed > 0:
            row['_keep_qty'] = float(row['quantity'])
        if pos.qty <= left + self._lot(coin) / 2:
            return pos
        row['_beyond'] = True
        return bg.Pos(pos.side, left, row.get('entry_fill_price'), pos.opened_ts)

    async def _sell_ours(self, user, ex, wallet, coin, row, pos, errors, since=None):
        """The reduce-only close of `pos` under the user's in-flight token, so no CLOSE job or second guardian task
        sells the same share meanwhile: (ok, oid), or None when nothing was sent because the user is taken (retried
        next round). The sale is its own task: a caller cut off (LANE_STALL_S) cannot release the token while the
        order thread still runs."""
        task = asyncio.ensure_future(self._sell_held(user, ex, wallet, coin, row, pos, errors, since))
        self._sells.add(task)
        task.add_done_callback(self._sell_done)
        return await asyncio.shield(task)

    def _sell_done(self, task):
        self._sells.discard(task)
        self._log_task(task)

    @staticmethod
    def _log_task(task):
        """A task whose caller may be gone: its error is still said."""
        if not task.cancelled() and task.exception() is not None:
            logger.error('GUARDIAN sale or order task raised: %r', task.exception())

    async def _sell_held(self, user, ex, wallet, coin, row, pos, errors, since):
        uid, rid = user['user_id'], row['id'] if row is not None else None
        if htl.sale_held(rid):
            await self._alarm(user, coin, 'SALE_UNPROVEN', 'critical', row=rid,
                              handling='an earlier sale of this row is not proven or counted yet: nothing is sent '
                                       'until it is; check the account')
            return None
        if follower_guard.is_inflight(uid):
            return None
        tok = follower_guard.mark(uid)                   # no await since the check: nobody got in between
        try:
            # a job or an entry may have run since the caller's checks. Not _busy(): it would see our own token
            if (await self._close_busy(uid, coin) or await self._fetchval(SQL_BUSY, uid, since)
                    or await self._close_waiting(row)):
                return None
            before = float(await self._fetchval(SQL_SOLD_BEFORE, rid) or 0) if row is not None else 0.0
            outcome = {'filled': 0.0, 'unproven': False}
            try:
                return await self._ladder(ex, wallet, coin, row, pos, errors, outcome)
            finally:
                if row is not None:
                    await self._count_sale(user, coin, rid, before, outcome)
        finally:
            follower_guard.clear(uid, tok)

    async def _count_sale(self, user, coin, rid, before, outcome):
        """Under the token: what was proven sold goes on the row; what cannot be told holds the row."""
        if outcome['unproven']:
            htl.hold_sale(rid)
        if outcome['filled'] > 0:
            total = round(before + outcome['filled'], 8)
            if not await self._write_sold(rid, total):
                htl.hold_sale(rid, total)
                await self._alarm(user, coin, 'SALE_NOT_COUNTED', 'critical', row=rid, close_fill_qty=total,
                                  handling='sold, but the row could not be written: retried; nothing more is sold '
                                           'for it until then')

    async def _write_sold(self, rid, total):
        try:
            await self._write(SQL_ROW_SOLD, rid, Decimal(repr(total)))
            return True
        except Exception as e:
            logger.critical('GUARDIAN sale of row %s not written: %r', rid, e)
            return False

    async def _retry_sold(self):
        for rid, entry in list(htl.unproven_sales.items()):
            if entry[1] is not None and await self._write_sold(rid, entry[1]):
                entry[1] = None

    async def _ladder(self, ex, wallet, coin, row, pos, errors, outcome):
        """(ok, oid), the proven fills added to `outcome`. With the customer's units beside ours, the ladder counts only its own fills (the shared ladder
        would re-read the position and sell theirs)."""
        row_id = row['id'] if row is not None else 0
        if row is None or not row.get('_beyond'):
            return await hl_close_with_verification(ex, self.info, wallet, coin, pos.side < 0, pos.qty,
                                                    self._round_price, source=GUARDIAN, executor=self._pool,
                                                    errors=errors, position_id=row_id, outcome=outcome)
        filled, close_oid, half = 0.0, None, self._lot(coin) / 2
        for i, slip in enumerate(CLOSE_LADDER):
            left = self._round_size(coin, pos.qty - filled)
            if left < half:
                break
            if i:
                await self._sleep(i)
            try:
                hl_rate.charge(hl_rate.W_ALL_MIDS, GUARDIAN)
                mid = float((await self._call(self.info.all_mids) or {}).get(coin) or 0)
                if mid <= 0:
                    errors.append('no mid price for %s' % coin)
                    continue
                px = self._round_price(mid * (1 + slip) if pos.side < 0 else mid * (1 - slip))
                outcome['unproven'] = True           # until this rung answers
                got, oid, error = await _send_rung(ex, self.info, wallet, coin, pos.side < 0, left, px,
                                                   source=GUARDIAN, executor=self._pool, position_id=row_id)
                outcome['unproven'] = got is None
                outcome['filled'] += got or 0.0
            except Exception as e:
                errors.append(repr(e)[:300])
                continue
            if got is None:                                  # unproven: nothing more is sent
                errors.append(str(error)[:300])
                break
            if got > 0:
                filled, close_oid = filled + got, oid
            else:
                errors.append(str(error)[:300])
        return filled >= pos.qty - half, close_oid

    # ------------------------------------------------------------------ recovery lane
    async def _recovery_lane(self, mode):
        rows = await self._fetch(SQL_LANE_ROWS)
        if not rows:
            return                                   # AC12: no needs_recovery row -> zero Hyperliquid calls
        by_user = {}
        for r in rows:
            by_user.setdefault(r['user_id'], []).append(r)
        if not await self._marks_or_cached('lane', lane=True, pending=len(rows)):
            return
        # QC A1 bound: phase 1 reads every user and acts on every live position; flat rows only queue their
        # CONFIRM_FLAT. Phase 2: ONE shared FLAT_CONFIRM_S sleep, then one re-read per queued user.
        # QC round 2: never-visited users first (newest row first), then the least recently started, so a tick
        # cut off by LANE_STALL_S (or stopped at LANE_PHASE1_S) never starves the same users tick after tick.
        self._lane_started = {u: t for u, t in self._lane_started.items() if u in by_user}
        order = sorted(by_user, key=lambda u: (self._lane_started.get(u, float('-inf')),
                                               -max(row_ts(r['opened_at']) or 0.0 for r in by_user[u])))
        self._lane_defer, self._lane_books = {}, {}
        t0 = self._clock()
        try:
            for i, uid in enumerate(order):
                if self._clock() - t0 >= LANE_PHASE1_S:
                    await self._alarm(None, '*', 'GUARDIAN_LANE_SLOW', 'warning', phase1_s=LANE_PHASE1_S,
                                      users_left=len(order) - i)
                    break
                self._lane_started[uid] = self._clock()
                await self._lane_guarded(self._lane_user(mode, by_user[uid]), by_user[uid][0])
            deferred, self._lane_defer = self._lane_defer, None
            if deferred:
                await self._sleep(bg.FLAT_CONFIRM_S)
                for uid, coins in deferred.items():
                    await self._lane_guarded(self._lane_confirm_user(mode, by_user[uid], coins), by_user[uid][0])
        finally:
            self._lane_defer, self._lane_books = None, {}

    async def _lane_guarded(self, coro, user):
        try:
            await coro
        except Exception as e:
            await self._alarm(user, '*', 'GUARDIAN_EXCEPTION', 'critical', where='lane_user', error=repr(e)[:200])

    async def _lane_confirm_user(self, mode, nr_rows, coins):
        """Phase 2 of a lane tick: the CONFIRM re-read (orders FIRST, position SECOND) of the coins queued in phase 1,
        made after the tick's shared FLAT_CONFIRM_S sleep; the pair logic then runs on it."""
        user = nr_rows[0]
        uid = user['user_id']
        since = max(r['opened_at'] for r in nr_rows)
        if await self._busy(uid, since=since, jobs=False):
            return await self._yield(user)
        wallet = self._wallet(user)
        if wallet is None:
            return
        book = await self._read_book(user, wallet, lane=True)
        if book is None:
            return
        self._lane_books[uid] = book
        await self._lane_user(mode, nr_rows, book=book, coins=coins)

    async def _lane_user(self, mode, nr_rows, book=None, coins=None):
        user = nr_rows[0]                            # lane rows carry the user's columns
        uid = user['user_id']
        since = max(r['opened_at'] for r in nr_rows)
        if book is None:
            if await self._busy(uid, since=since, jobs=False):
                return await self._yield(user)
            wallet = self._wallet(user)
            if wallet is None:
                return await self._alarm(user, '*', 'GUARDIAN_CANNOT_TRADE', 'critical', error='no wallet address')
            book = await self._read_book(user, wallet, lane=True)
            if book is None:
                return
        else:
            wallet = self._wallet(user)
        if await self._busy(uid, since=since, jobs=False):
            return await self._yield(user)
        rows = await self._fetch(SQL_USER_ROWS, uid)
        for coin in sorted(coins if coins is not None else {self._coin(r) for r in nr_rows}):
            pair = [r for r in rows if self._coin(r) == coin]
            await self._lane_pair(mode, user, wallet, coin, pair, book[0], book[1], since)

    async def _lane_pair(self, mode, user, wallet, coin, pair, raw, state, since):
        if await self._close_busy(user['user_id'], coin):
            return await self._yield(user, coin)
        active = [r for r in pair if r['status'] in ACTIVE_STATUSES]
        pos, legs = self._pos(state, coin), self._legs(raw, coin)
        await self._count_unread(user, coin, pos, active)
        if pos is bg.UNKNOWN or legs is bg.UNKNOWN:
            return await self._alarm(user, coin, 'GUARDIAN_READ_UNKNOWN', 'warning')
        ours = await self._own_legs(user, wallet, coin, pair, raw, lane=True)
        verdict = None
        # before the row policy: a customer's own larger or opposite position must not keep a never-entered row
        if (len(active) == 1 and active[0]['status'] == 'needs_recovery' and isinstance(pos, bg.Pos)
                and self._entry_unknown(active[0])):
            verdict = await self._settle_pending(user, wallet, coin, active[0], pos)
            if verdict is None:
                return
        left = closed = None
        if len(active) == 1 and isinstance(pos, bg.Pos):
            same = pos.side == row_side(active[0])
            left, closed, proven = await self._remaining(user, wallet, coin, active[0], pos, legs)
            if isinstance(verdict, tuple):
                left = min(left, verdict[1])
                proven = proven or not left
            if not same and (left or not proven):     # the other side and our share not proven over: the row policy
                left = None
            elif not proven:
                if active[0]['status'] == 'needs_recovery' and left:
                    await self._sl_only(user, wallet, coin, active[0], pos, legs, left, ours, dry=False, lane=True,
                                        since=since)
                return
        if left is not None:
            if not left:                           # nothing of ours is left: the monitor records it from 'open'
                if active[0]['status'] != 'needs_recovery' or await self._busy(user['user_id'], since=since,
                                                                              coin=coin):
                    return
                outcome = await self._entry_outcome(user, wallet, coin, active[0])
                if outcome is None:
                    return await self._entry_unreadable(user, coin, active[0])
                if outcome[0] == 'filled':
                    return await self._hand_over(user, coin, active[0], outcome)
                await self._write(SQL_ROW_OPEN, active[0]['id'], float(active[0]['quantity']), None)
                return
            pos = self._clip(coin, active[0], pos, left, closed)
        row, code = await self._select(user, wallet, coin, active, pos, lane=True)
        if code or row is None or row['status'] != 'needs_recovery':
            return
        if verdict == 'fills' and not await self._prove_entry(user, wallet, coin, row, pos):
            return
        row['_ours'] = {oid for oid, row_id in ours.items() if row_id == row['id']}
        rec = self._rec(row)
        if rec is not None and await self._adopt_row_legs(user, coin, row, rec, pos, legs):
            rec = self._rec(row)
        if mode == 'enforce' and rec is not None:
            if row.get('_extra_oids') and isinstance(pos, bg.Pos):   # the row must name the covering leg it keeps
                await self._replace_recorded_legs(user, coin, row, rec, pos, legs, off_level=True)
                rec = self._rec(row)
            return await self._invariant(user, wallet, coin, row, rec, pair, pos, legs, dry=False, lane=True,
                                         since=since)
        if rec is None:
            await self._alarm(user, coin, 'ROW_LEVELS_INVALID', 'critical', row=row['id'])
        await self._legacy_recovery(user, wallet, coin, row, rec, pos, legs, since)

    async def _prove_entry(self, user, wallet, coin, row, pos):
        """A pre-row from before entry cloids, with a live position: True, after recording the entry order id, only
        when the fills show that ONE opening order, started within ENTRY_PROOF_S of opened_at, still accounts for the live
        size (its fills minus every exit-side fill since). Anything else is never closed or bracketed: the IOC may
        never have opened it. A read error is retried on the next tick."""
        opened = row_ts(row['opened_at'])
        fills = await self._entry_fills(user, wallet, coin, row)
        if fills is None:
            return False
        entry_side, exit_side = ('buy', 'sell') if row_side(row) > 0 else ('sell', 'buy')
        mine = [f for f in fills if f['side'] == entry_side and f['opening'] is True and f['ts_ms'] is not None
                and f['order_id'] is not None]
        oids = sorted({f['order_id'] for f in mine})
        if len(oids) == 1:
            first = min(f['ts_ms'] for f in mine)
            net = (sum(f['sz'] for f in mine)
                   - sum(f['sz'] for f in fills
                         if f['side'] == exit_side and f['ts_ms'] is not None and f['ts_ms'] >= first))
            if first <= (opened + ENTRY_PROOF_S) * 1000 and net >= pos.qty - self._lot(coin) / 2:
                await self._write(SQL_ROW_ENTRY, row['id'], oids[0])
                row['entry_order_id'] = oids[0]
                return True
        await self._unproven(user, coin, row, pos, oids=oids)
        return False

    async def _adopt_row_legs(self, user, coin, row, rec, pos, legs):
        """Our legs whose ids were never saved: a leg whose cloid names this row (row['_ours']), reduce-only,
        exit-side, of the right kind at the row's recorded level and no larger than the row. A leg of that shape
        without the proof is left alone with an alarm. Records the first match on a row without that id (True when one was);
        further matches are duplicates of a re-sent leg, cancelled with the row's legs. Coverage of the live size
        is not judged here (_bracket_intact / decide() do)."""
        adopted = False
        exit_side = 'sell' if rec.side > 0 else 'buy'
        max_qty = float(row.get('quantity') or 0)
        max_qty = min(max_qty, row.get('_max_leg', max_qty)) + self._lot(coin) / 2
        specs = (('sl_order_id', SQL_ROW_SL, bg.STOP_MARKET, rec.sl),
                 ('tp_order_id', SQL_ROW_TP, bg.TP_TRIGGER_LIMIT, rec.tp))
        for key, sql, kind, level in specs[:len(self._leg_keys(row))]:
            tol = max(self._tick(coin), abs(level) * 1e-9)
            match = [l for l in legs
                     if l.side == exit_side and l.kind == kind and l.reduce_only and not l.close_position
                     and l.trigger is not None and abs(l.trigger - level) <= tol
                     and l.qty is not None and l.qty <= max_qty and real_oid(l.oid) is not None]
            unproven = [l.oid for l in match
                        if l.oid not in row.get('_ours', ()) and l.oid != real_oid(row.get(key))]
            if unproven:
                await self._alarm(user, coin, 'ROW_LEG_UNPROVEN', 'warning', row=row['id'], leg=key, oids=unproven,
                                  handling='not ours by id or client order id: left alone')
            match = [l for l in match if l.oid in row.get('_ours', ())]
            if not match:
                continue
            if real_oid(row.get(key)) is None:
                await self._write(sql, row['id'], match[0].oid)
                row[key] = match[0].oid
                await self._alarm(user, coin, 'ROW_LEG_ADOPTED', 'info', row=row['id'], leg=key, oid=match[0].oid)
                adopted = True
            extra = {l.oid for l in match} - {real_oid(row.get(key))}
            if extra:
                row.setdefault('_extra_oids', set()).update(extra)
                self._retired.setdefault(user['user_id'], set()).update(extra)
        return adopted

    async def _legacy_recovery(self, user, wallet, coin, row, rec, pos, legs, since):
        """Today's Kraken legacy rule for needs_recovery rows (shadow/off, or invalid levels) with the rev 3
        safety edits. A7: a valid SL and TP resting at the row's recorded levels restore the row to 'open'."""
        if pos is None:
            return await self._recovery_flat(user, wallet, coin, row, since)
        if rec is not None and self._bracket_intact(pos, rec, legs, coin):
            if row.get('_extra_oids') and not await self._cancel_duplicates(user, coin, row, rec, pos, legs, since):
                return
            return await self._restore_open(user, wallet, coin, row, pos)
        # P1: our stop rests at its level and full size; a missing or unreadable TP is no reason to sell
        if await self._our_stop_proven(user, coin, row, rec, pos, legs):
            if not is_hold(row):
                await self._alarm(user, coin, 'TP_MISSING', 'warning', row=row['id'],
                                  handling='the SL rests; not closed: check the take profit')
            return await self._restore_open(user, wallet, coin, row, pos)
        if await self._busy(user['user_id'], since=since, coin=coin):
            return await self._yield(user, coin)
        if await self._close_waiting(row):          # a stop only, whatever the mode: the CLOSE job does the close
            if rec is None:
                return await self._no_close_while_waiting(user, coin, row)
            return await self._invariant(user, wallet, coin, row, rec, [row], pos, legs, dry=False, lane=True,
                                         since=since)
        if not await self._can_trade(user, coin):
            return
        ex = await self._exchange(user, coin, lane=True)
        if ex is None:
            return
        errors = []
        sold = await self._sell_ours(user, ex, wallet, coin, row, pos, errors, since)
        if sold is None:
            return await self._yield(user, coin)
        ok, close_oid = sold
        if not ok:
            await self._note_mutation_error(user, coin, ' | '.join(errors))       # QC voice-6
            return await self._alarm(user, coin, 'GUARDIAN_RECOVERY_CLOSE_FAILED', 'critical', row=row['id'],
                                     qty=pos.qty)
        await self._alarm(user, coin, 'GUARDIAN_RECOVERY_CLOSE', 'warning', row=row['id'], qty=pos.qty,
                          close_oid=close_oid)
        await self._close_recovery_row(user, ex, wallet, coin, row)

    async def _our_stop_proven(self, user, coin, row, rec, pos, legs):
        level = rec.sl if rec is not None else row.get('target_sl')
        if not level or float(level) <= 0:
            return False
        stop = types.SimpleNamespace(sl=float(level))
        return self._own_sl_covers(pos, stop, legs, coin, row)

    async def _cancel_duplicates(self, user, coin, row, rec, pos, legs, since):
        """Duplicate legs of an intact bracket, cancelled before the row goes 'open' (nothing looks for them
        later in shadow / off). A recorded leg is replaced first when it is gone or too small and a duplicate
        covers; otherwise the recorded legs are never touched. True when the row may be restored."""
        if await self._busy(user['user_id'], since=since, coin=coin):
            await self._yield(user, coin)
            return False
        # always: a customer's own whole-position stop also makes the bracket look covered without our real SL
        await self._replace_recorded_legs(user, coin, row, rec, pos, legs)
        oids = sorted(row['_extra_oids'])
        if not oids:                        # the only match took a stale id's place: nothing left to cancel
            return True
        ex = await self._exchange(user, coin, lane=True) if await self._can_trade(user, coin) else None
        if ex is None:
            await self._alarm(user, coin, 'ROW_DUPLICATE_LEGS_KEPT', 'critical', row=row['id'], oids=oids,
                              handling='cannot trade: cancel these duplicate orders by hand')
            return True
        # without the duplicates the recorded legs must still cover: a short recorded leg beside a full-size
        # "duplicate" would otherwise lose the covering SL and be restored naked in part (A5). A customer's own
        # whole-position stop satisfies decide(), so our recorded SL must also cover by itself.
        drops_sl = any(l.oid in row['_extra_oids'] and l.kind == bg.STOP_MARKET for l in legs)
        if (not self._covers_without_extras(pos, rec, legs, coin, row)
                or (drops_sl and not self._own_sl_covers(pos, rec, legs, coin, row))):
            await self._alarm(user, coin, 'ROW_DUPLICATE_LEGS_NEEDED', 'critical', row=row['id'], oids=oids,
                              handling='the recorded legs do not cover without these: nothing cancelled; '
                                       'check the account')
            return False
        failed = [oid for oid in oids if not await cancel_order_verified(
            ex, coin, oid, 'row %s duplicate leg' % row['id'], executor=self._pool, source=GUARDIAN)]
        if failed:
            await self._alarm(user, coin, 'ROW_DUPLICATE_CANCEL_FAILED', 'critical', row=row['id'], oids=failed)
            return False
        return True

    def _covers_without_extras(self, pos, rec, legs, coin, row):
        return self._bracket_intact(pos, rec, [l for l in legs if l.oid not in row['_extra_oids']], coin)

    def _at_level(self, leg, level, coin):
        return leg.trigger is not None and abs(leg.trigger - level) <= max(self._tick(coin), abs(level) * 1e-9)

    def _own_sl_covers(self, pos, rec, legs, coin, row):
        """The row's recorded SL rests at the row's level at full size, whatever stops the customer added."""
        oid = real_oid(row.get('sl_order_id'))
        return any(l.oid == oid and l.kind == bg.STOP_MARKET and l.side == ('sell' if pos.side > 0 else 'buy')
                   and self._at_level(l, rec.sl, coin)
                   and (l.qty is None or l.qty >= pos.qty - self._lot(coin) / 2) for l in legs)

    async def _replace_recorded_legs(self, user, coin, row, rec, pos, legs, off_level=False):
        """The ONLY case where a recorded leg id is replaced: it is not on the book, or does not fit the position
        (SL: too small; TP: not its exact size, as bg.decide requires), while a duplicate (same side, kind and
        level) does. The row takes that oid and the old leg, if it still rests, becomes the duplicate.
        off_level (enforce, whose level policy replaces moved legs): a recorded leg away from the row's level is
        replaced too. An SL id gone from the book with only short duplicates takes the largest: an unrecorded stop
        would be cancelled as an extra when the customer's own whole-position stop covers."""
        exit_side = 'sell' if pos.side > 0 else 'buy'
        specs = (('sl_order_id', SQL_ROW_SL, bg.STOP_MARKET), ('tp_order_id', SQL_ROW_TP, bg.TP_TRIGGER_LIMIT))
        for key, sql, kind in specs[:len(self._leg_keys(row))]:
            def covers(l):
                if l.side != exit_side or l.kind != kind:
                    return False
                over = 0.0 if l.qty is None else l.qty - pos.qty
                return over >= -self._lot(coin) / 2 and (key == 'sl_order_id' or over <= self._lot(coin) / 2)
            old = real_oid(row.get(key))
            recorded = next((l for l in legs if l.oid == old), None)
            level = rec.sl if key == 'sl_order_id' else rec.tp
            if recorded is not None and covers(recorded) and not (
                    off_level and not self._at_level(recorded, level, coin)):
                continue
            new = next((l for l in legs if l.oid in row['_extra_oids'] and covers(l)), None)
            if new is None and recorded is None and key == 'sl_order_id':
                new = max((l for l in legs if l.oid in row['_extra_oids'] and l.side == exit_side and l.kind == kind),
                          key=lambda l: l.qty or 0.0, default=None)
            if new is None:
                continue
            await self._write(sql, row['id'], new.oid)
            row[key] = new.oid
            row['_extra_oids'].discard(new.oid)
            if recorded is not None:
                row['_extra_oids'].add(old)
                self._retired.setdefault(user['user_id'], set()).add(old)
            await self._alarm(user, coin, 'ROW_LEG_REPLACED', 'info', row=row['id'], leg=key, old=old, oid=new.oid)

    async def _close_recovery_row(self, user, ex, wallet, coin, row):
        """A needs_recovery row whose position was just closed (verified flat): cancel the row's own leg ids, then
        hand a filled entry to the monitor ('closed' only when nothing of ours ever filled). CA-B8-3: a failed cancel keeps the row needs_recovery, as _recovery_flat does (the lane retries it
        and marks it 'closed_manual' once the legs are gone), and raises a critical alarm."""
        if not await self._cancel_row_legs(ex, coin, row):
            return await self._alarm(user, coin, 'GUARDIAN_RECOVERY_CANCEL_FAILED', 'critical', row=row['id'])
        outcome = await self._entry_outcome(user, wallet, coin, row)
        if outcome is None:
            return await self._entry_unreadable(user, coin, row)
        if outcome[0] == 'filled':
            return await self._hand_over(user, coin, row, outcome)
        await self._write(SQL_ROW_STATUS, row['id'], 'closed')

    async def _recovery_flat(self, user, wallet, coin, row, since):
        """needs_recovery row, coin flat: CONFIRM re-read after 5 s; only once confirmed flat for >= 240 s (I5) are
        the row's own leg ids cancelled and the row ended (_end_flat_row)."""
        confirmed, _, _ = await self._confirm_flat(user, wallet, coin, lane=True, since=since)
        if not confirmed:
            return
        flat_s = self._flat.note_confirmed_flat(row['id'], self._epoch())
        if flat_s < bg.FLAT_PERSIST_S:
            return
        if await self._busy(user['user_id'], since=since, coin=coin):
            return await self._yield(user, coin)
        if any(real_oid(row.get(k)) for k in ('sl_order_id', 'tp_order_id')) or row.get('_ours'):
            if not await self._can_trade(user, coin):
                return
            ex = await self._exchange(user, coin, lane=True)
            if ex is None:
                return
            if not await self._cancel_row_legs(ex, coin, row):        # retried next tick
                return await self._alarm(user, coin, 'GUARDIAN_RECOVERY_CANCEL_FAILED', 'critical', row=row['id'])
        await self._end_flat_row(user, wallet, coin, row, since, flat_s=int(flat_s))

    def _bracket_intact(self, pos, rec, legs, coin):
        """A7: a valid SL AND a valid TP rest at the recorded levels (decide() wants no PLACE and no CLOSE)."""
        if rec.side != pos.side:
            return False
        acts = bg.decide(pos, rec, legs, {}, self._tick(coin), self._lot(coin), self._epoch(),
                         level_policy=follower_guard.DECIDE_LEVEL_POLICY)
        return not any(a.kind in ('PLACE_SL', 'PLACE_TP', 'CLOSE') for a in acts)

    async def _restore_open(self, user, wallet, coin, row, pos):
        """needs_recovery -> 'open' after a restore (guarded UPDATE, I17), with what our entry filled and its price;
        the live qty and entryPx only when that cannot be told (the monitor prices from the fills itself)."""
        qty, price = row.get('_keep_qty', pos.qty), pos.entry_px
        outcome = await self._entry_outcome(user, wallet, coin, row)
        if outcome is not None and outcome[0] == 'filled':
            qty, price = outcome[2], outcome[3]
        await self._write(SQL_ROW_OPEN, row['id'], qty, price)
        await self._alarm(user, coin, 'GUARDIAN_RECOVERY_RESTORED', 'warning', row=row['id'], qty=qty)

    async def _cancel_row_legs(self, ex, coin, row):
        """Cancel the row's own real leg ids, then any duplicate legs found by _adopt_row_legs ('success' or
        already gone = done). False if any cancel failed."""
        ok = True
        for key in ('sl_order_id', 'tp_order_id'):
            oid = real_oid(row.get(key))
            if oid is not None and not await cancel_order_verified(ex, coin, oid, 'row %s %s' % (row['id'], key),
                                                                   executor=self._pool, source=GUARDIAN):
                ok = False
        recorded = {real_oid(row.get(k)) for k in ('sl_order_id', 'tp_order_id')}
        for oid in sorted((set(row.get('_extra_oids', ())) | set(row.get('_ours', ()))) - recorded):
            if not await cancel_order_verified(ex, coin, oid, 'row %s duplicate leg' % row['id'],
                                               executor=self._pool, source=GUARDIAN):
                ok = False
        return ok

    # ------------------------------------------------------------------ invariant (lane enforce + full pass)
    async def _invariant(self, user, wallet, coin, row, rec, pair, pos, legs, dry, lane, since=None, deadline=None):
        """decide() -> CONFIRM_FLAT -> filter_actions -> ChurnGuard -> executor (enforce) or GUARDIAN_WOULD_*.
        I12: _busy is read right before each decide() and a busy user yields. decide() returns [] while in flight,
        and that [] must never reach the empty-plan restore below: it would set a naked row to 'open' (I17, I19)."""
        uid = user['user_id']
        tick, lot = self._tick(coin), self._lot(coin)
        mark = self._marks.get(coin) if self._marks_fresh() else None
        ref = {'mark': mark} if mark else {}
        now = self._epoch()
        in_flight = await self._busy(uid, since=since, coin=coin)
        if in_flight:
            return await self._yield(user, coin)
        # beside the customer's units an order of ours larger than our share would sell theirs: planned as absent,
        # then cancelled below (after its replacement)
        big = []
        if row is not None and row.get('_beyond') and isinstance(pos, bg.Pos):
            mine = service_oids(pair) | self._retired.get(uid, set())
            big = [l for l in legs if l.oid in mine and l.qty is not None and l.qty > pos.qty + lot / 2]
            legs = [l for l in legs if l not in big]
        acts = bg.decide(pos, rec, legs, ref, tick, lot, now, in_flight=in_flight,
                         level_policy=follower_guard.DECIDE_LEVEL_POLICY)
        if any(a.kind == 'CONFIRM_FLAT' for a in acts):
            confirmed, legs, pos = await self._confirm_flat(user, wallet, coin, lane, deadline, since=since)
            if not confirmed:
                return
            now = self._epoch()
            flat_since = None
            if row is not None:
                flat_s = self._flat.note_confirmed_flat(row['id'], now)
                if row['status'] == 'needs_recovery' and flat_s < bg.FLAT_PERSIST_S:
                    return                           # I5: 240 s of confirmed flat before 'closed_manual'
                flat_since = now - flat_s
            in_flight = await self._busy(uid, since=since, coin=coin)
            if in_flight:
                return await self._yield(user, coin)
            acts = bg.decide(None, rec, legs, {}, tick, lot, now, flat_confirmed=True, flat_since=flat_since,
                             in_flight=in_flight, level_policy=follower_guard.DECIDE_LEVEL_POLICY)
        hold = row is not None and is_hold(row)
        if hold:                                     # it has no take profit to know the level of
            acts = [a for a in acts if a.code != 'TP_LEVEL_UNKNOWN']
        owned = service_oids(pair) | self._retired.get(uid, set())
        if isinstance(pos, bg.Pos):
            acts = self._keep_own_stops(acts, owned, pos, rec, legs, ref, tick, lot, now)
        # from the RAW plan: filter_actions / ChurnGuard may drop the action that says the SL does not cover
        uncovered = any(a.kind in ('PLACE_SL', 'CLOSE') for a in acts)
        if (hold and not dry and any(a.kind == 'CLOSE' for a in acts) and await self._close_waiting(row)):
            # no sale beside a waiting job either way; a stale mark must not leave the hold without its stop
            acts = [await self._hold_close(coin, row, pos, a) if a.kind == 'CLOSE' else a for a in acts]
        if any(a.kind in ('PLACE_TP', 'CLOSE') for a in acts) and await self._close_waiting(row):
            closing = any(a.kind == 'CLOSE' for a in acts)
            if closing:
                await self._no_close_while_waiting(user, coin, row)
            acts = [a for a in acts if a.kind not in ('PLACE_TP', 'CLOSE')
                    and not (closing and a.kind == 'CANCEL' and a.leg is not None and a.leg.kind in bg.SL_KINDS)]
        acts, alarms = filter_actions(acts, row, owned, pos=pos if isinstance(pos, bg.Pos) else None, ref_px=mark)
        churn = self._churn.setdefault((uid, coin, row['id'] if row else None), bg.ChurnGuard())
        # our last stop still rests, only larger than what is left of our share (our own exit part-filled): the
        # resize is maintenance, not a lost stop. One that VANISHED stays counted
        if churn.placed['SL'] and churn.placed['SL'][-1][1] in {l.oid for l in big}:
            churn.placed['SL'].pop()
        planned = acts
        acts, more = churn.filter(acts, legs, now, qty=pos.qty if isinstance(pos, bg.Pos) else None, rec=rec)
        if hold and any(a.code == 'SL_UNMAINTAINABLE' for a in acts):
            acts = planned                           # a hold is never sold for churn: placed again, alarm kept
        # S2: an oversized stop of ours goes only when its replacement is in the final plan (placed first) or a
        # correctly sized stop of ours already rests; a customer's stop or a held-back PLACE_SL does not count
        sized = big and any(l.oid in mine and l.kind in bg.SL_KINDS and l.qty is not None
                            and abs(l.qty - pos.qty) <= lot / 2 for l in legs)
        for leg in big:
            if leg.kind in bg.SL_KINDS and not (sized or any(a.kind == 'PLACE_SL' for a in acts)):
                continue
            if not any(a.kind == 'CLOSE' for a in acts):
                acts.append(bg.Action('CANCEL', 'OVER_OUR_SHARE', leg=leg))
        for code, severity, ctx in alarms + more:
            await self._alarm(user, coin, code, severity, **ctx)
        for a in acts:
            if a.kind == 'ALARM':
                await self._alarm(user, coin, a.code, a.severity)
        acts = [a for a in acts if a.kind != 'ALARM']
        # QC voice-1 + parity 2.2: from the raw plan as well as the final one
        if (dry and isinstance(pos, bg.Pos)
                and (uncovered or any(a.kind in ('PLACE_SL', 'CLOSE') for a in acts))):
            await self._shadow_sl_missing(user, coin, row, pos.qty, [self._stop_state(pos, rec, legs + big, coin)],
                                          [a.code for a in acts if a.kind in ('PLACE_SL', 'CLOSE')])
        if not acts:                                 # decided while not in flight
            if row is not None and row['status'] == 'needs_recovery' and isinstance(pos, bg.Pos) and not dry:
                if uncovered:                        # never 'open' without a covering SL (a deferred TP still restores)
                    return await self._alarm(user, coin, 'RECOVERY_SL_UNCOVERED', 'critical', row=row['id'],
                                             qty=pos.qty)
                await self._restore_open(user, wallet, coin, row, pos)
            return
        if dry:
            self._count('would', len(acts))
            for a in acts:
                await self._alarm(user, coin, 'GUARDIAN_WOULD_' + a.kind, 'info', code=a.code, level=a.level,
                                  qty=a.qty, oid=a.leg.oid if a.leg is not None else None)
            return
        await self._execute(user, wallet, coin, row, pos, acts, churn, lane, since, deadline, legs=legs)

    @staticmethod
    def _keep_own_stops(acts, owned, pos, rec, legs, ref, tick, lot, now):
        """A customer's stop may make the position count as covered; it never gets one of our stops cancelled. With
        no replacement in the plan, an SL of ours is cancelled only if the plan over our orders alone cancels it too
        and places nothing."""
        def our_stop(a):
            return a.kind == 'CANCEL' and a.leg is not None and a.leg.kind in bg.SL_KINDS and a.leg.oid in owned
        if not any(our_stop(a) for a in acts) or any(a.kind == 'PLACE_SL' for a in acts):
            return acts
        alone = bg.decide(pos, rec, [l for l in legs if l.oid in owned], ref, tick, lot, now,
                          level_policy=follower_guard.DECIDE_LEVEL_POLICY)
        if any(a.kind in ('PLACE_SL', 'CLOSE') for a in alone):
            return [a for a in acts if not our_stop(a)]
        allowed = {a.leg.oid for a in alone if a.kind == 'CANCEL' and a.leg is not None}
        return [a for a in acts if not our_stop(a) or a.leg.oid in allowed]

    async def _execute(self, user, wallet, coin, row, pos, acts, churn, lane, since=None, deadline=None, legs=None):
        """Make-before-break executor: _busy re-checked before every mutation; a failed PLACE_SL closes and
        stops the plan (the SL cancels after it never run); a PLACE_SL that yielded to execute_trade between
        attempts stops the plan too (CA-B8-1: no CANCEL may follow a replacement SL that was not placed);
        CLOSE ends the plan; a row is marked 'closed_manual' only when every cancel before it succeeded.
        QC round 2: a PLACE_SL whose outcome stays unknown (timed out, re-read failed) stops the plan WITHOUT a
        close - an SL may rest - with a critical SL_PLACE_UNKNOWN; the next round re-decides from fresh reads."""
        uid = user['user_id']
        ex, cancels_ok = None, True
        for a in acts:
            if a.kind == 'CLOSE' and row is not None and is_hold(row):
                a = await self._hold_close(coin, row, pos, a)
            if await self._busy(uid, since=since, coin=coin):
                return await self._yield(user, coin)
            if a.kind == 'MARK_ROW_CLOSED_MANUAL':
                if cancels_ok:
                    await self._end_flat_row(user, wallet, coin, row, since)
                else:
                    await self._alarm(user, coin, 'GUARDIAN_RECOVERY_CANCEL_FAILED', 'critical', row=row['id'])
                continue
            if ex is None:
                if not await self._can_trade(user, coin):
                    return
                ex = await self._exchange(user, coin, lane, deadline)
                if ex is None:
                    return
            if a.kind == 'PLACE_SL':
                placed = await self._place_sl(user, ex, coin, row, pos, a, churn, since, wallet=wallet)
                if placed == SL_YIELDED:
                    return await self._yield(user, coin)     # CA-B8-1 (I2, I16): the next tick re-decides
                if placed == SL_FLAT:
                    return                                   # stale plan: the next round reads afresh
                if placed == SL_UNKNOWN:
                    return await self._alarm(user, coin, 'SL_PLACE_UNKNOWN', 'critical', level=a.level, qty=a.qty,
                                             handling='an SL may rest on Hyperliquid: not closed; re-decided '
                                                      'from fresh reads next round')
                if not placed:
                    if row is not None and row['status'] == 'open' and is_hold(row):
                        return await self._alarm(user, coin, 'HOLD_SL_REPLACE_FAILED', 'critical', row=row['id'],
                                                 level=a.level, qty=a.qty,
                                                 handling='not sold: the stop is tried again next pass; place it '
                                                          'by hand')
                    return await self._close(user, ex, wallet, coin, row, pos, 'SL_REPAIR_FAILED_CLOSED', since)
            elif a.kind == 'PLACE_TP':
                placed = await self._place_tp(user, ex, coin, row, pos, a, churn, since, wallet=wallet)
                if placed == SL_YIELDED:
                    return await self._yield(user, coin)
                if placed == SL_FLAT:
                    return
            elif a.kind == 'CANCEL':
                cancels_ok = await cancel_order_verified(ex, coin, a.leg.oid, 'guardian %s' % a.code,
                                                         executor=self._pool, source=GUARDIAN) and cancels_ok
            elif a.kind == 'CLOSE':
                return await self._close(user, ex, wallet, coin, row, pos, a.code, since)

    async def _hold_close(self, coin, row, pos, action):
        """A hold is sold by price only on a mark read now and at or past its stop. Anything else, an unreadable mark
        included, places the stop instead (HL rejects one that would fill at once: alarmed, never sold)."""
        stop, mark = float(row['target_sl']), None
        try:
            await self._refresh_marks(lane=True)
            mark = self._marks.get(coin)
        except Exception as e:
            await self._alarm(None, coin, 'GUARDIAN_READ_FAILED', 'warning', where='hold_close_marks',
                              error=repr(e)[:200])
        if mark and bg.beyond_sl(pos.side, mark, stop):
            return action
        return bg.Action('PLACE_SL', 'SL_REPAIRED', 'critical', level=stop, qty=pos.qty)

    async def _place_leg(self, user, ex, coin, row, pos, level, qty, leg, cloid=None):
        """One PLACE_SL / PLACE_TP under its own client order id: (oid, None) once resting (or already triggered),
        (None, None) when rejected, (None, SubmitResult) when the outcome is unknown (never re-sent as-is)."""
        px = self._round_price(level)
        sz = self._round_size(coin, qty if qty is not None else pos.qty)
        order_type = sl_order_type(px) if leg == 'SL' else tp_order_type(px)
        cloid = cloid or hl_orders.make_cloid(hl_orders.Leg.SL if leg == 'SL' else hl_orders.Leg.TP,
                                              row['id'] if row is not None else 0, hl_orders.next_sequence())
        # its own task, marked before the first await: a caller cut off (LANE_STALL_S) leaves the thread running
        task = self._sending[cloid] = asyncio.ensure_future(
            self._submit(cloid, ex, coin, pos.side < 0, sz, px, order_type, True, cloid,
                         clock=self._epoch, source=GUARDIAN))
        task.add_done_callback(self._log_task)
        if leg == 'SL':
            # its own task: the lane is cut off at LANE_STALL_S and the pass has no cut-off
            watch = asyncio.ensure_future(self._watch_send(task, user, coin, row, cloid))
            self._watches.add(watch)
            watch.add_done_callback(self._watches.discard)
            watch.add_done_callback(self._log_task)
        res = await asyncio.shield(task)
        if res.outcome in (hl_orders.Outcome.RESTING, hl_orders.Outcome.FILLED):
            return str(res.oid), None
        await self._note_mutation_error(user, coin, res.response if res.response is not None else res.error)
        logger.warning('GUARDIAN %s placement %s for %s: %s', leg, res.outcome.value, coin, str(res.error)[:200])
        return None, res if res.outcome == hl_orders.Outcome.UNKNOWN else None

    async def _watch_send(self, task, user, coin, row, cloid):
        """A stop send still running after SEND_STUCK_S: critical alarm. Nothing is cancelled or re-sent (a second stop
        is a decision for the next round)."""
        done, _ = await asyncio.wait({task}, timeout=SEND_STUCK_S)
        if not done:
            await self._alarm(user, coin, 'SL_SEND_STUCK', 'critical', row=row['id'] if row is not None else None,
                              cloid=cloid, after_s=SEND_STUCK_S,
                              handling='the stop may not be resting: check the account')

    async def _submit(self, cloid, *args, **kwargs):
        try:
            res = await self._call(hl_orders.submit, *args, **kwargs)
            self._sent_expiry[cloid] = res.expires_at_ms
            return res
        except BaseException:
            # the thread has ended, so whatever expiry it signed with is at most this
            self._sent_expiry[cloid] = int(self._epoch() * 1000) + hl_orders.EXPIRES_IN_MS
            raise
        finally:
            self._sending.pop(cloid, None)

    async def _place_sl(self, user, ex, coin, row, pos, a, churn, since=None, wallet=None, record=True,
                        cloid=None):
        """True once an SL rests, False after SL_PLACE_ATTEMPTS failures (the caller closes), SL_YIELDED when
        the user went in flight between attempts (CA-B8-1: the caller stops the whole plan), or SL_UNKNOWN.
        An attempt with an unknown outcome is settled by its own cloid (never by level and size: a customer's stop
        can sit there): resting is adopted; not there counts as a failed attempt and the next one is sent, the
        old one cancelled once one rests; unreadable returns SL_UNKNOWN (never close while an SL may rest)."""
        uid = user['user_id']
        for attempt in range(bg.SL_PLACE_ATTEMPTS):
            if attempt:
                await self._sleep(attempt)
                if await self._busy(uid, since=since, coin=coin):
                    return SL_YIELDED                # yield to execute_trade; the next tick re-decides
            if await self._side_gone(wallet, coin, pos):     # unreadable: the SL is sent anyway
                return SL_FLAT
            oid, sent = await self._place_leg(user, ex, coin, row, pos, a.level, a.qty, 'SL', cloid)
            # a fixed cloid is re-sent only while HL holds nothing under it: behind a rejected record a later,
            # accepted send could not be told from the rejected one
            if oid is None and sent is None and cloid:
                held = await self._call(hl_orders.resolve, self.info, wallet, cloid, self._expiry_of(cloid),
                                        clock=self._epoch, sleep=order_utils._thread_sleep, source=GUARDIAN)
                # rejected = nothing is in flight, so 'unknownOid' means HL holds nothing under it
                if held.state != hl_orders.State.ABSENT and not held.unknown_oid:
                    return False
            if sent is not None:
                oid = await self._find_placed_sl(user, wallet, coin, sent)
                if oid is PLACE_UNKNOWN or (oid is None and cloid):    # one fixed cloid: never sent over a send
                    return SL_UNKNOWN
                if oid is None:
                    self._superseded.setdefault(uid, []).append((coin, sent.cloid, sent.expires_at_ms))
                else:
                    await self._alarm(user, coin, 'SL_ADOPTED_AFTER_TIMEOUT', 'warning', level=a.level, oid=oid)
            if oid is not None:
                churn.note_placed('SL', oid, self._epoch())
                old = real_oid(row.get('sl_order_id')) if row is not None else None
                if old is not None and old != oid:
                    self._retired.setdefault(uid, set()).add(old)
                if row is not None and record:
                    await self._write(SQL_ROW_SL, row['id'], oid)
                await self._alarm(user, coin, 'SL_REPAIRED', 'critical', level=a.level, qty=a.qty, oid=oid)
                self._cancel_superseded_sls(user, ex, coin)
                return True
        return False

    def _cancel_superseded_sls(self, user, ex, coin):
        """Only once this coin has its stop (or is closed): until then an old attempt may be its protection."""
        uid = user['user_id']
        kept = self._superseded.pop(uid, [])
        mine = [(c, e) for k, c, e in kept if k == coin]
        others = [x for x in kept if x[0] != coin]
        if others:
            self._superseded[uid] = others
        cancel_superseded(ex, coin, mine, executor=self._pool, source=GUARDIAN, user=user.get('email', 'unknown'))

    async def _find_placed_sl(self, user, wallet, coin, sent):
        """After UNKNOWN_RECHECK_S, orderStatus of the attempt's own cloid: its oid when it rests (or already
        triggered), None when HL does not have it resting, PLACE_UNKNOWN when that cannot be read. Used for the
        SL and the TP."""
        if wallet is None:
            return PLACE_UNKNOWN
        await self._sleep(UNKNOWN_RECHECK_S)
        try:
            found = await resolve_call(self.info, wallet, sent.cloid, sent.expires_at_ms, executor=self._pool,
                                       source=GUARDIAN)
        except Exception as e:
            await self._alarm(user, coin, 'GUARDIAN_READ_FAILED', 'warning', where='sl_recheck', error=repr(e)[:200])
            return PLACE_UNKNOWN
        if found.oid is not None and found.status in ('open', 'triggered', 'filled'):
            return str(found.oid)
        if found.unknown_oid or found.state == hl_orders.State.ABSENT or found.status is not None:
            return None
        await self._alarm(user, coin, 'GUARDIAN_READ_FAILED', 'warning', where='sl_recheck', error='orderStatus')
        return PLACE_UNKNOWN

    async def _place_tp(self, user, ex, coin, row, pos, a, churn, since=None, wallet=None):
        """Up to TP_PLACE_ATTEMPTS. An unreadable outcome is not re-sent. SL_YIELDED when the user went in flight
        between attempts. A TP is never protection: every attempt that may still land is cancelled by cloid."""
        uid = user['user_id']
        email = user.get('email', 'unknown')
        oid, superseded = None, []
        for attempt in range(TP_PLACE_ATTEMPTS):
            if attempt:
                await self._sleep(attempt)
                if await self._busy(uid, since=since, coin=coin):
                    cancel_superseded(ex, coin, superseded, executor=self._pool, source=GUARDIAN, user=email)
                    return SL_YIELDED
            gone = await self._side_gone(wallet, coin, pos)
            if gone is not False:                    # a TP is never sent blind
                cancel_superseded(ex, coin, superseded, executor=self._pool, source=GUARDIAN, user=email)
                if gone is None:
                    await self._alarm(user, coin, 'TP_SKIPPED_UNREADABLE', 'warning', level=a.level,
                                      handling='the position could not be re-read: no take profit sent this round')
                return SL_FLAT if gone else None
            oid, sent = await self._place_leg(user, ex, coin, row, pos, a.level, a.qty, 'TP')
            if sent is not None:
                oid = await self._find_placed_sl(user, wallet, coin, sent)
                if oid is PLACE_UNKNOWN or oid is None:
                    superseded.append((sent.cloid, sent.expires_at_ms))
                if oid is PLACE_UNKNOWN:
                    oid = None                       # a TP never closes: the next round re-decides from its reads
                    break
            if oid is not None:
                break
        cancel_superseded(ex, coin, superseded, executor=self._pool, source=GUARDIAN, user=email)
        now = self._epoch()
        if oid is None:
            churn.note_place_failed('TP', now)
            return await self._alarm(user, coin, 'TP_PLACE_FAILED', 'warning', level=a.level)
        churn.note_placed('TP', oid, now)
        old = real_oid(row.get('tp_order_id')) if row is not None else None
        if old is not None and old != oid:
            self._retired.setdefault(uid, set()).add(old)
        if row is not None:
            await self._write(SQL_ROW_TP, row['id'], oid)
        await self._alarm(user, coin, 'TP_REPAIRED', 'warning', level=a.level, oid=oid)

    async def _close(self, user, ex, wallet, coin, row, pos, code, since=None):
        """Reduce-only, flat-verified close. A needs_recovery row becomes 'closed' once its legs are cancelled
        (_close_recovery_row, CA-B8-3); an 'open' row is left to position_monitor, which records the P&L and then
        cancels the leftover leg."""
        if await self._close_waiting(row):                # e.g. the stop could not be placed
            return await self._no_close_while_waiting(user, coin, row)
        errors = []
        sold = await self._sell_ours(user, ex, wallet, coin, row, pos, errors, since)
        if sold is None:
            return await self._yield(user, coin)
        ok, close_oid = sold
        if not ok:
            await self._note_mutation_error(user, coin, ' | '.join(errors))       # QC voice-6
            return await self._alarm(user, coin, 'GUARDIAN_CLOSE_FAILED', 'critical', code=code, qty=pos.qty)
        await self._alarm(user, coin, 'GUARDIAN_CLOSE', 'critical', code=code, qty=pos.qty, close_oid=close_oid)
        self._cancel_superseded_sls(user, ex, coin)
        if row is not None and row['status'] == 'needs_recovery':
            await self._close_recovery_row(user, ex, wallet, coin, row)

    # ------------------------------------------------------------------ full pass
    async def _pass_loop(self):
        tick = 0
        while True:
            t0 = self._clock()
            try:
                mode = follower_guard.guardian_mode(MODES)
                if mode != 'off':
                    left = await self._signal_window_left()
                    if left:
                        logger.info('GUARDIAN_PASS_DEFERRED_SIGNAL wait=%.0fs', left)
                        await self._sleep(left)         # not asked again: a later signal cannot hold the tick off
                        mode, t0 = follower_guard.guardian_mode(MODES), self._clock()
                if mode != 'off':
                    full, tick = tick % FULL_EVERY == 0, tick + 1
                    dry = mode != 'enforce'
                    self._just_entered = {}
                    self._next_open = await self._pass(dry, self._next_open, t0 + PASS_S, full=full)
                    await self._look_again(dry, t0 + PASS_S)
            except Exception as e:
                await self._alarm(None, '*', 'GUARDIAN_EXCEPTION', 'critical', where='pass', error=repr(e)[:200])
            await self._sleep(max(1.0, PASS_S - (self._clock() - t0)))

    async def _look_again(self, dry, next_tick):
        """The first look after an entry: users with an open row whom only their acknowledgment window held back are
        run alone the moment it ends, if that is before the next tick. Once: a second yield waits for the tick."""
        due, self._just_entered = self._just_entered or {}, None
        due = {uid: at for uid, at in due.items() if at < next_tick}
        while due:
            await self._sleep(max(0.0, min(due.values()) - self._clock()))
            ready = {uid for uid, at in due.items() if at <= self._clock()}
            if ready:
                due = {uid: at for uid, at in due.items() if uid not in ready}
                await self._pass(dry, 0, next_tick, only=ready)

    async def _note_just_entered(self, uid, urows):
        if (self._just_entered is None or not any(r['status'] == 'open' for r in urows)
                or follower_guard.is_inflight(uid)):
            return
        left = await self._fetchval(SQL_ACK_LEFT, uid)
        if left is not None:
            self._just_entered[uid] = self._clock() + max(0.0, float(left)) + 1.0

    async def _pass(self, dry, start, deadline, full=True, only=None):
        """One tick (full = everyone, else the users with an 'open' row). Returns the index the next tick's open-row
        users resume from after GUARDIAN_BUDGET; the others' index is kept in _next_other.
        QC voice-15: every pass ends with a 'GUARDIAN_PASS dry=.. users=done/total books_read=.. would=..
        read_failures=.. elapsed=..' heartbeat line, so a shadow review can tell 'ran, found nothing' from 'never ran'."""
        t0 = self._clock()
        self._pass_stats = stats = {'done': 0, 'users': 0, 'books': 0, 'would': 0, 'read_failures': 0}
        try:
            return await self._pass_body(dry, start, deadline, full, only)
        finally:
            self._pass_stats = None
            logger.info('GUARDIAN_PASS dry=%s users=%d/%d books_read=%d would=%d read_failures=%d elapsed=%.1fs full=%s',
                        dry, stats['done'], stats['users'], stats['books'], stats['would'], stats['read_failures'],
                        self._clock() - t0, full)

    def _count(self, key, n=1):
        if self._pass_stats is not None:
            self._pass_stats[key] += n

    async def _pass_body(self, dry, start, deadline, full, only=None):
        t_start, self._tick_weight = self._clock(), 0
        users = await self._fetch(SQL_PASS_USERS)
        rows = await self._fetch(SQL_PASS_ROWS)
        by_user = {}
        for r in rows:
            by_user.setdefault(r['user_id'], []).append(r)
        self._flat.gc([r['id'] for r in rows if r['status'] in ACTIVE_STATUSES])
        rowed = {(r['user_id'], self._coin(r)) for r in rows if r['status'] in ACTIVE_STATUSES}
        self._coin_unread = {k: v for k, v in self._coin_unread.items() if k in rowed}
        order = self._pass_order(users, by_user, full)
        if only is not None:
            order = [u for u in order if u['user_id'] in only]
        if not order:
            return 0
        try:
            if not await self._marks_or_cached('pass', lane=False, deadline=deadline):
                return start
        except GuardianBudget:
            await self._alarm(None, '*', 'GUARDIAN_BUDGET', 'critical', done=0, users=len(order))
            return start
        n = len(order)
        self._count('users', n)
        # parity 2.1: open-row users first, always from the shared index; the rest of an everyone tick after them
        opened = [u for u in order if any(r['status'] == 'open' for r in by_user.get(u['user_id'], []))]
        others = order[len(opened):]
        if only is not None:
            opened, others, start = order, [], 0
        if others:       # so that they are reached, the open-row part ends early when it would fill the tick
            start = await self._serve(opened, start, by_user, dry, deadline - (1 - OPEN_SHARE) * PASS_S,
                                      cap=OPEN_SHARE * hl_rate.GUARDIAN_PER_MIN * PASS_S / 60)
            self._next_other = await self._serve(others, self._next_other, by_user, dry, deadline)
        else:
            start = await self._serve(opened, start, by_user, dry, deadline)
        elapsed = self._clock() - t_start
        if elapsed > 0.8 * PASS_S:
            await self._alarm(None, '*', 'GUARDIAN_PASS_SLOW', 'warning', elapsed_s=int(elapsed), users=n)
        return start

    async def _serve(self, order, start, by_user, dry, deadline, cap=None):
        """Users of `order` round-robin from `start` until the deadline (or `cap` weight). Returns the index to resume
        from, 0 when all were served."""
        n = len(order)
        if not n:
            return 0
        start %= n
        for k in range(n):
            i = (start + k) % n
            if k and (self._clock() > deadline or (cap is not None and self._tick_weight + USER_WEIGHT > cap)):
                await self._alarm(None, '*', 'GUARDIAN_BUDGET', 'critical', done=k, users=n)
                return i
            try:
                await self._pass_user(order[i], by_user.get(order[i]['user_id'], []), dry, deadline)
                self._count('done')
            except GuardianBudget:
                await self._alarm(None, '*', 'GUARDIAN_BUDGET', 'critical', done=k, users=n)
                return i
            except Exception as e:
                self._count('done')
                await self._alarm(order[i], '*', 'GUARDIAN_EXCEPTION', 'critical', where='pass_user',
                                  error=repr(e)[:200])
        return 0

    def _pass_order(self, users, by_user, full=True):
        """'open' rows first (all an open-row tick reads), then other active users, then users with a row closed in
        the last 60 min whose legs are not yet verified clean."""
        now = self._epoch()
        first, second, third = [], [], []
        for u in users:
            rows = by_user.get(u['user_id'], [])
            if any(r['status'] == 'open' for r in rows):
                first.append(u)
            elif u.get('agent_active') or any(r['status'] in ACTIVE_STATUSES for r in rows):
                second.append(u)
            elif any(self._unverified_recent_close(r, now) for r in rows):
                third.append(u)
        return first + second + third if full else first

    def _unverified_recent_close(self, r, now):
        """A row closed within RECENT_CLOSED_S (last_fill_at) whose legs are not yet verified gone from the book."""
        ts = row_ts(r.get('last_fill_at'))
        return (r['status'] not in ACTIVE_STATUSES and r['id'] not in self._clean_rows
                and ts is not None and now - ts < RECENT_CLOSED_S)

    def _needs_book(self, urows):
        """CA-B8-2 (capacity): an active row, or an unverified row closed within 60 min, earns the full book read
        (frontend_open_orders 20 + user_state 2) at once; anyone else only after the 2-weight screen shows a live
        position."""
        now = self._epoch()
        return any(r['status'] in ACTIVE_STATUSES or self._unverified_recent_close(r, now) for r in urows)

    async def _pass_user(self, user, urows, dry, deadline):
        uid = user['user_id']
        if await self._busy(uid, jobs=False):
            await self._note_just_entered(uid, urows)
            return await self._yield(user)
        wallet = self._wallet(user)
        if wallet is None:
            return await self._alarm(user, '*', 'GUARDIAN_CANNOT_TRADE', 'critical', error='no wallet address')
        if not self._needs_book(urows):              # parity 2.1: a rowed user is read in full, no screen first
            try:
                screen = await self._get(hl_rate.W_USER_STATE, self.info.user_state, wallet, deadline=deadline)
            except GuardianBudget:
                raise
            except Exception as e:
                self._count('read_failures')
                return await self._read_failed(user, 'GUARDIAN_READ_FAILED', where='screen', error=repr(e)[:200])
            try:
                live = self._live_coins(screen)
            except (AttributeError, TypeError, ValueError):
                self._count('read_failures')
                return await self._read_failed(user, 'GUARDIAN_READ_UNKNOWN', where='screen')
            if not live:
                self._read_failures[uid] = 0         # CA-B8-4: a recognised screen was this user's whole read
                return
        book = await self._read_book(user, wallet, lane=False, deadline=deadline)
        if book is None:
            return
        raw, state = book
        if await self._busy(uid, jobs=False):
            await self._note_just_entered(uid, urows)
            return await self._yield(user)
        try:
            coins = self._live_coins(state)
        except ValueError:
            return await self._alarm(user, '*', 'GUARDIAN_READ_UNKNOWN', 'warning')
        by_coin = {}
        for r in urows:
            by_coin.setdefault(self._coin(r), []).append(r)
        owned = service_oids(urows) | self._retired.get(uid, set())
        coins |= {c for c, rs in by_coin.items() if any(r['status'] in ACTIVE_STATUSES for r in rs)}
        if isinstance(raw, list):
            coins |= {o.get('coin') for o in raw
                      if isinstance(o, dict) and (str(o.get('oid')) in owned or o.get('coin') in by_coin)}
        for coin in sorted(c for c in coins if c):
            await self._pass_pair(user, wallet, coin, by_coin.get(coin, []), raw, state, dry, deadline)
        if isinstance(raw, list):
            resting = {str(o.get('oid')) for o in raw if isinstance(o, dict)}
            for r in urows:
                if r['status'] not in ACTIVE_STATUSES and not (
                        {real_oid(r.get('tp_order_id')), real_oid(r.get('sl_order_id'))} & resting):
                    self._clean_rows.add(r['id'])

    async def _pass_pair(self, user, wallet, coin, pair, raw, state, dry, deadline):
        uid = user['user_id']
        active = [r for r in pair if r['status'] in ACTIVE_STATUSES]
        if any(r['status'] == 'needs_recovery' for r in active):
            return                                   # the recovery lane owns this pair (incl. its ambiguity alarm)
        if await self._close_busy(uid, coin):
            return await self._yield(user, coin)
        pos, legs = self._pos(state, coin), self._legs(raw, coin)
        await self._count_unread(user, coin, pos, active)
        if pos is bg.UNKNOWN or legs is bg.UNKNOWN:
            return await self._alarm(user, coin, 'GUARDIAN_READ_UNKNOWN', 'warning')
        if len(active) == 1 and isinstance(pos, bg.Pos) and pos.side == row_side(active[0]):
            left, closed, proven = await self._remaining(user, wallet, coin, active[0], pos, legs)
            if not left:                           # closed: the monitor's to record, no order at all
                return
            if not proven:
                ours = await self._own_legs(user, wallet, coin, pair, raw, lane=False, deadline=deadline)
                return await self._sl_only(user, wallet, coin, active[0], pos, legs, left, ours, dry=dry, lane=False,
                                           deadline=deadline)
            pos = self._clip(coin, active[0], pos, left, closed)
        row, code = await self._select(user, wallet, coin, active, pos, lane=False, deadline=deadline)
        if code:
            return
        if row is None and pos is not None:
            return await self._rowless_position(user, coin, pos, legs)
        if row is not None and pos is None:
            return await self._open_row_flat(user, wallet, coin, row, deadline)
        ours = await self._own_legs(user, wallet, coin, pair, raw, lane=False, deadline=deadline)
        owned = service_oids(pair) | self._retired.get(uid, set())
        if row is None:
            if not any(l.oid in owned for l in legs):
                return                               # flat, rowless, nothing of ours on the book
            return await self._invariant(user, wallet, coin, None, None, pair, None, legs, dry, lane=False,
                                         deadline=deadline)
        rec = self._rec(row)
        if rec is None:
            return await self._alarm(user, coin, 'ROW_LEVELS_INVALID', 'critical', row=row['id'])
        if not dry and row['status'] == 'open' and is_hold(row):
            # a stop of ours whose id never reached the row (a timed-out send, the blind stop) would read as a
            # foreign order to the entry path. Only by cloid; never larger than our share (the fills are proven here)
            row['_ours'] = {oid for oid, row_id in ours.items() if row_id == row['id']}
            row['_max_leg'] = pos.qty
            if await self._adopt_row_legs(user, coin, row, rec, pos, legs):
                rec = self._rec(row)
            if row.get('_extra_oids'):
                await self._replace_recorded_legs(user, coin, row, rec, pos, legs, off_level=True)
                rec = self._rec(row)
        await self._invariant(user, wallet, coin, row, rec, pair, pos, legs, dry, lane=False, deadline=deadline)

    async def _open_row_flat(self, user, wallet, coin, row, deadline):
        """'open' row, coin flat: CONFIRM re-read, FlatTracker, no decide / cancel / UPDATE (position_monitor
        records the close, then cancels the leftover leg); FLAT_ROW_UNRECORDED once confirmed flat > 600 s."""
        confirmed, _, _ = await self._confirm_flat(user, wallet, coin, lane=False, deadline=deadline)
        if not confirmed:
            return
        flat_s = self._flat.note_confirmed_flat(row['id'], self._epoch())
        if flat_s > follower_guard.FLAT_ROW_UNRECORDED_S:
            await self._alarm(user, coin, 'FLAT_ROW_UNRECORDED', 'warning', row=row['id'], flat_s=int(flat_s))

    @staticmethod
    def _has_exit_stop(pos, legs):
        """Any exit-side stop leg (reduce-only / close-position, incl. positionTpsl rows) at any level or size."""
        exit_side = 'sell' if pos.side > 0 else 'buy'
        return any(l.side == exit_side and l.kind in bg.SL_KINDS and (l.reduce_only or l.close_position)
                   for l in (legs if isinstance(legs, list) else ()))

    async def _rowless_position(self, user, coin, pos, legs):
        """Positions the service did not open keep today's behaviour on HL: alarm only (critical when naked)."""
        if self._has_exit_stop(pos, legs):
            await self._alarm(user, coin, 'UNTRACKED_POSITION_NO_ROW', 'warning', qty=pos.qty, side=pos.side)
        else:
            await self._alarm(user, coin, 'UNTRACKED_NAKED_POSITION', 'critical', qty=pos.qty, side=pos.side)


async def start_position_guardian(db_pool):
    """Start the HL position guardian (call from main.py startup; it waits START_DELAY_S itself)."""
    guardian = HLPositionGuardian(db_pool)
    await guardian.run()
