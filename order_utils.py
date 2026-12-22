"""
Order Utilities with Retry Logic & Email Notifications - Hyperliquid
=====================================================================

Provides robust order execution with:
- Automatic retry on failures (3 attempts, exponential backoff); an unknown outcome is looked up by client order
  id (hl_orders), never blindly re-sent
- Email notifications via Resend on failures
- Detailed logging

Hyperliquid SDK adaptation:
- entry: one hl_orders.submit per shot (hosted_trading_loop._entry_shot)
- TP: exchange.order() with trigger (limit, reduce_only)
- SL: exchange.order() with trigger (market, reduce_only)

Author: Nike Rocket Team
"""

import asyncio
import functools
import logging
import os
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, Optional
from datetime import datetime

import aiohttp

import follower_guard
import hl_orders
import hl_rate

# Setup logging
logger = logging.getLogger("ORDER_UTILS")

# Configuration
MAX_RETRIES = 3
INITIAL_BACKOFF = 1.0  # seconds
MAX_BACKOFF = 8.0  # seconds

# the trading path's SDK calls run here, off the event loop (the guardian and the monitor have their own pools)
SDK_POOL = ThreadPoolExecutor(max_workers=8, thread_name_prefix='hl-sdk')
RESOLVE_POLL_S = 1.0
RESOLVE_PAST_EXPIRY_MS = 10_000   # stop asking this long after the order's expiry
RESOLVE_MAX_POLLS = 26            # 15 s expiry + 10 s at one poll a second
UNREADABLE_READS = 5              # an SL / TP whose status cannot be read is asked about this often ...
UNREADABLE_MAX_S = 5.0            # ... and no further read starts after this long: the position may be naked
_mono = time.monotonic
_wall = time.time                 # tests patch order_utils._wall / _thread_sleep
_thread_sleep = time.sleep


async def sdk_call(executor, fn, *args, **kwargs):
    """fn(*args) in a thread (SDK_POOL when executor is None): an HL request never blocks the event loop."""
    return await asyncio.get_running_loop().run_in_executor(executor or SDK_POOL,
                                                            functools.partial(fn, *args, **kwargs))


async def resolve_call(info, wallet, cloid, expires_at_ms, *, executor=None, source='trading'):
    """One hl_orders.resolve in a thread."""
    return await sdk_call(executor, hl_orders.resolve, info, wallet, cloid, expires_at_ms, clock=_wall,
                          sleep=_thread_sleep, source=source)


async def settle_order(info, wallet, cloid, expires_at_ms, *, executor=None, source='trading'):
    """Ask once a second until the order is final (ABSENT, or known and no longer open) or 10 s past its expiry."""
    for _ in range(RESOLVE_MAX_POLLS):
        await asyncio.sleep(RESOLVE_POLL_S)
        r = await resolve_call(info, wallet, cloid, expires_at_ms, executor=executor, source=source)
        if r.state == hl_orders.State.ABSENT or (r.state == hl_orders.State.KNOWN and r.status != 'open'):
            break
        if _wall() * 1000 > expires_at_ms + RESOLVE_PAST_EXPIRY_MS:
            break
    return r


def _unreadable(r) -> bool:
    """orderStatus gave no answer at all (not even 'unknownOid')."""
    return r.state == hl_orders.State.UNKNOWN and r.status is None and not r.unknown_oid


async def _read_leg(info, wallet, cloid, expires_at_ms, executor):
    """A leg with an unknown outcome: read once a second while unreadable. Each read charges hl_rate."""
    start = _mono()
    for _ in range(UNREADABLE_READS):
        await asyncio.sleep(RESOLVE_POLL_S)
        found = await resolve_call(info, wallet, cloid, expires_at_ms, executor=executor)
        if not _unreadable(found) or _mono() - start >= UNREADABLE_MAX_S:
            break
    return found


def _locked_cancel(exchange, coin, oid, source):
    """exchange.cancel under the Exchange's signing lock (submit() makes the SDK read expires_after twice)."""
    with hl_orders.exchange_lock(exchange):
        hl_rate.charge(hl_rate.W_ACTION, source)
        return exchange.cancel(coin, oid)


# ==================== WAVE 1 HELPERS (shared with hosted_trading_loop / position_guardian) ====================


class HLOrderRejected(Exception):
    """Hyperliquid answered and rejected the order (nothing filled): the entry may be retried as today."""


# HTTP 4xx answers that do not prove the request was never processed (request timeout / client closed request)
_AMBIGUOUS_4XX = (408, 499)


def definitive_rejection(exc) -> bool:
    """QC round 2: True when an exception from exchange.order proves nothing was accepted - HLOrderRejected, or
    the SDK's ClientError (hyperliquid.utils.error, HTTP 4xx such as 429, raised before any matching) other than
    the ambiguous 408 / 499. Timeouts, dropped connections, ServerError (5xx) and anything else stay unknown."""
    if isinstance(exc, HLOrderRejected):
        return True
    code = getattr(exc, 'status_code', None)
    return (type(exc).__name__ == 'ClientError' and isinstance(code, int) and not isinstance(code, bool)
            and 400 <= code < 500 and code not in _AMBIGUOUS_4XX)


def sl_order_type(trigger_px: float) -> Dict:
    """Stop-loss trigger dict (stop-MARKET): the entry path and the guardian send exactly this."""
    return {"trigger": {"isMarket": True, "triggerPx": trigger_px, "tpsl": "sl"}}


def tp_order_type(trigger_px: float) -> Dict:
    """Take-profit trigger dict (trigger-LIMIT at the level): the entry path and the guardian send exactly this."""
    return {"trigger": {"isMarket": False, "triggerPx": trigger_px, "tpsl": "tp"}}


def first_status(result):
    """statuses[0] of a Hyperliquid exchange response, or None for any other shape."""
    try:
        return ((result.get("response") or {}).get("data") or {}).get("statuses", [None])[0]
    except (AttributeError, IndexError, TypeError):
        return None


def cancel_result_ok(result) -> bool:
    """A3: True only for statuses[0] == 'success' or an error saying the order no longer rests
    (already canceled / filled / never placed). An envelope 'ok' with any other inner error is a FAILURE."""
    if not isinstance(result, dict) or result.get("status") != "ok":
        return False
    st = first_status(result)
    if st == "success":
        return True
    if isinstance(st, dict):
        err = str(st.get("error", "")).lower()
        return "already canceled" in err or "never placed" in err or "filled" in err
    return False

# Resend email configuration
RESEND_API_KEY = os.getenv("RESEND_API_KEY", "")
RESEND_API_URL = "https://api.resend.com/emails"
FROM_EMAIL = os.getenv("FROM_EMAIL", "$NIKEPIG's Massive Rocket <noreply@rocket.nikepig.com>")
ADMIN_EMAIL = os.getenv("ADMIN_EMAIL", "calebws87@gmail.com")


async def notify_admin(
    title: str,
    details: Dict[str, Any],
    level: str = "warning"  # "info", "warning", "error"
) -> bool:
    """
    Send notification to admin via Resend email.
    """
    if not RESEND_API_KEY:
        logger.warning("⚠️ RESEND_API_KEY not set - notification skipped")
        return False
    
    prefixes = {
        "info": "ℹ️ INFO",
        "warning": "⚠️ WARNING", 
        "error": "🚨 CRITICAL",
        "success": "✅ SUCCESS",
    }
    prefix = prefixes.get(level, prefixes["warning"])
    subject = f"{prefix}: {title}"
    
    html_rows = ""
    for key, value in details.items():
        html_rows += f"""
        <tr>
            <td style="padding: 8px; border: 1px solid #ddd; font-weight: bold; background: #f5f5f5;">{key.replace('_', ' ').title()}</td>
            <td style="padding: 8px; border: 1px solid #ddd; word-break: break-all;">{value}</td>
        </tr>
        """
    
    colors = {
        "info": "#3498db",
        "warning": "#f39c12",
        "error": "#e74c3c",
        "success": "#2ecc71",
    }
    color = colors.get(level, colors["warning"])
    
    html_body = f"""
    <html>
    <body style="font-family: Arial, sans-serif; padding: 20px;">
        <div style="border-left: 4px solid {color}; padding-left: 15px; margin-bottom: 20px;">
            <h2 style="color: {color}; margin: 0;">{title}</h2>
            <p style="color: #666; margin: 5px 0;">Nike Rocket HL Alert - {datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S')} UTC</p>
        </div>
        
        <table style="border-collapse: collapse; width: 100%; max-width: 600px;">
            {html_rows}
        </table>
        
        <p style="color: #999; font-size: 12px; margin-top: 20px;">
            This is an automated notification from noreply@rocket.nikepig.com.
        </p>
    </body>
    </html>
    """
    
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(
                RESEND_API_URL,
                headers={
                    "Authorization": f"Bearer {RESEND_API_KEY}",
                    "Content-Type": "application/json"
                },
                json={
                    "from": FROM_EMAIL,
                    "to": [ADMIN_EMAIL],
                    "subject": subject,
                    "html": html_body
                },
                timeout=aiohttp.ClientTimeout(total=10)
            ) as resp:
                if resp.status in (200, 201):
                    logger.info(f"✅ Email notification sent: {title}")
                    return True
                else:
                    error_text = await resp.text()
                    logger.warning(f"⚠️ Resend API returned {resp.status}: {error_text}")
                    return False
                    
    except Exception as e:
        logger.error(f"❌ Failed to send email notification: {e}")
        return False


# ==================== HYPERLIQUID ORDER PLACEMENT WITH RETRY ====================


async def _place_trigger_with_retry(kind, exchange, coin, is_buy, quantity, price, order_type, user_email,
                                    user_api_key, info, wallet, position_id, executor):
    """
    One reduce-only trigger leg, up to MAX_RETRIES attempts, each with its own client order id.
    Returns (result, superseded, last_error, attempts_log). result = {'id', 'unexpected'} once a leg rests (or its
    trigger already fired), {'unknown': True} when the outcome could not be read (never re-sent: it may rest), None
    after MAX_RETRIES failed attempts. superseded = [(cloid, expires_at_ms)] of attempts that may still land.
    """
    leg = hl_orders.Leg.SL if kind == 'SL' else hl_orders.Leg.TP
    backoff = INITIAL_BACKOFF
    attempts_log, superseded, unexpected, last_error = [], [], False, None
    for attempt in range(1, MAX_RETRIES + 1):
        logger.info(f"📝 Placing {kind} order (attempt {attempt}/{MAX_RETRIES})...")
        cloid = hl_orders.make_cloid(leg, position_id, attempt)
        res = await sdk_call(executor, hl_orders.submit, exchange, coin, is_buy, quantity, price, order_type, True,
                             cloid, clock=_wall)
        if res.outcome in (hl_orders.Outcome.RESTING, hl_orders.Outcome.FILLED):
            logger.info(f"✅ {kind} order placed: oid={res.oid}")
            return {"id": str(res.oid), "unexpected": unexpected}, superseded, None, attempts_log
        last_error = res.error
        if res.outcome == hl_orders.Outcome.UNKNOWN:
            reply = res.response
            if isinstance(reply, dict) and reply.get('status') == 'ok' and not unexpected:
                unexpected = True
                _spawn_background(_notify_unexpected_status(kind, coin, first_status(reply), user_email,
                                                            user_api_key))
            found = await _read_leg(info, wallet, cloid, res.expires_at_ms, executor)
            if found.oid is not None and found.status in ('open', 'triggered', 'filled'):
                logger.info(f"✅ {kind} order found by its client id: oid={found.oid}")
                return {"id": str(found.oid), "unexpected": unexpected}, superseded, None, attempts_log
            if found.unknown_oid:       # not there yet, not proven absent: a duplicate beats a naked position
                superseded.append((cloid, res.expires_at_ms))
                attempts_log.append(f"Attempt {attempt}: not at Hyperliquid ({res.error})")
                continue
            if _unreadable(found):
                logger.critical(f"🚨 {kind} {coin}: outcome unreadable - NOT re-sending (it may rest)")
                if kind != 'SL':
                    superseded.append((cloid, res.expires_at_ms))
                return {"unknown": True, "unexpected": unexpected}, superseded, last_error, attempts_log
            last_error = f"order {found.status or 'never landed'}"
        attempts_log.append(f"Attempt {attempt}: {str(last_error)[:200]}")
        logger.warning(f"⚠️ {kind} failed (attempt {attempt}/{MAX_RETRIES}): {str(last_error)[:200]}")
        if attempt < MAX_RETRIES:
            logger.info(f"⏳ Retrying in {backoff:.1f}s...")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, MAX_BACKOFF)
    logger.error(f"❌ {kind} order FAILED after {MAX_RETRIES} attempts")
    return None, superseded, last_error, attempts_log


def cancel_superseded(exchange, coin, superseded, *, executor=None, source='trading', user='unknown'):
    """Cancel, by client order id and in the background, attempts that a later order replaced: each once its
    expiry + 5 s has passed (nothing can land after that)."""
    for cloid, expires_at_ms in superseded or ():
        _spawn_background(_cancel_after_expiry(exchange, coin, cloid, expires_at_ms, executor, source, user))


async def _cancel_after_expiry(exchange, coin, cloid, expires_at_ms, executor, source, user):
    await asyncio.sleep(max(0.0, (expires_at_ms + hl_orders.ABSENT_AFTER_EXPIRY_MS) / 1000 - _wall()) + 0.5)
    try:
        reply = await sdk_call(executor, hl_orders.cancel_by_cloid, exchange, coin, cloid, source=source)
    except Exception as e:
        reply = e
    if not cancel_result_ok(reply):
        await notify_admin(
            title="SUPERSEDED_ORDER_CANCEL_FAILED (HL)",
            details={"User": user, "Coin": coin, "Client Order Id": cloid, "Error": str(reply)[:300],
                     "Handling": "A replaced order may rest on Hyperliquid: cancel it if it is there"},
            level="error")


async def place_tp_order_with_retry(
    exchange,
    coin: str,
    is_buy: bool,
    quantity: float,
    tp_price: float,
    user_email: str = "unknown",
    user_api_key: str = "unknown",
    *,
    info,
    wallet: str,
    position_id: int,
    executor=None
) -> Optional[Dict]:
    """
    Place Take-Profit trigger order with retry: {'id', 'unexpected'} once it rests, {'unknown': True,
    'unexpected'} when its outcome cannot be read (the caller keeps the position under its SL), else None.
    A TP is never protection: every attempt that may still land is cancelled by client id.
    """
    result, superseded, last_error, attempts_log = await _place_trigger_with_retry(
        'TP', exchange, coin, is_buy, quantity, tp_price, tp_order_type(tp_price), user_email, user_api_key,
        info, wallet, position_id, executor)
    cancel_superseded(exchange, coin, superseded, executor=executor, user=user_email)
    if result:
        return result
    await notify_admin(
        title="🚨 DANGER: TP Order Failed (HL)",
        details={
            "Severity": "CRITICAL - Position may be UNPROTECTED",
            "User": user_email,
            "API Key": user_api_key[:20] + "..." if len(user_api_key) > 20 else user_api_key,
            "Coin": coin,
            "TP Price": tp_price,
            "Attempts": "\n".join(attempts_log),
            "Final Error": str(last_error)[:500],
        },
        level="error"
    )
    return None


async def place_sl_order_with_retry(
    exchange,
    coin: str,
    is_buy: bool,
    quantity: float,
    sl_price: float,
    user_email: str = "unknown",
    user_api_key: str = "unknown",
    *,
    info,
    wallet: str,
    position_id: int,
    executor=None
) -> Optional[Dict]:
    """
    Place Stop-Loss trigger order with retry. Returns:
    - {'id', 'unexpected'}: the stop rests;
    - {'unknown': True}: unreadable outcome, a stop may rest - the caller must NOT close;
    - {'superseded': [...]}: no stop, but those attempts may still land - cancel them once the position is closed;
    - None: no stop.
    """
    result, superseded, last_error, attempts_log = await _place_trigger_with_retry(
        'SL', exchange, coin, is_buy, quantity, sl_price, sl_order_type(sl_price), user_email, user_api_key,
        info, wallet, position_id, executor)
    if result:
        if result.get('id'):
            cancel_superseded(exchange, coin, superseded, executor=executor, user=user_email)
        return result
    await notify_admin(
        title="🚨 DANGER: SL Order Failed (HL)",
        details={
            "Severity": "CRITICAL - Position UNPROTECTED",
            "User": user_email,
            "API Key": user_api_key[:20] + "..." if len(user_api_key) > 20 else user_api_key,
            "Coin": coin,
            "SL Price": sl_price,
            "Attempts": "\n".join(attempts_log),
            "Final Error": str(last_error)[:500],
        },
        level="error"
    )
    return {"superseded": superseded} if superseded else None


async def cancel_order_with_retry(
    exchange,
    coin: str,
    order_id: int,
    order_description: str = "Order",
    user_email: str = "unknown",
    user_api_key: str = "unknown",
    notify_on_failure: bool = True
) -> bool:
    """
    Cancel an order with retry.
    
    Hyperliquid: exchange.cancel(coin, oid)
    """
    backoff = INITIAL_BACKOFF
    last_error = None
    
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            result = await sdk_call(None, _locked_cancel, exchange, coin, order_id, 'trading')

            status = result.get("status", "")
            if status == "ok":
                logger.info(f"✅ {order_description} cancelled: oid={order_id}")
                return True
            else:
                raise Exception(f"Cancel failed: {result}")
                
        except Exception as e:
            last_error = e
            error_msg = str(e)[:200]
            
            # Order might already be filled/cancelled
            if "not found" in error_msg.lower() or "already" in error_msg.lower():
                logger.info(f"ℹ️ {order_description} already filled/cancelled")
                return True
            
            logger.warning(f"⚠️ Cancel failed (attempt {attempt}/{MAX_RETRIES}): {error_msg}")
            
            if attempt < MAX_RETRIES:
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, MAX_BACKOFF)
    
    logger.error(f"❌ Failed to cancel {order_description} after {MAX_RETRIES} attempts")
    
    if notify_on_failure:
        await notify_admin(
            title=f"⚠️ Failed to Cancel {order_description} (HL)",
            details={
                "User": user_email,
                "Order ID": order_id,
                "Coin": coin,
                "Error": str(last_error)[:500],
            },
            level="warning"
        )
    
    return False


async def cancel_order_verified(
    exchange,
    coin: str,
    order_id,
    order_description: str = "Order",
    executor=None,
    source: str = "trading"
) -> bool:
    """
    A3: cancel that trusts only the inner status (cancel_result_ok): 'success', or an error saying the order
    no longer rests. 3 attempts with backoff; the SDK call runs on `executor` (SDK_POOL when None);
    every attempt is charged to hl_rate `source`. False for an unusable oid (e.g. 'unknown').
    """
    try:
        oid = int(order_id)
    except (TypeError, ValueError):
        logger.error(f"❌ {order_description}: unusable oid {order_id!r} - cannot cancel")
        return False
    backoff = INITIAL_BACKOFF
    last = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            last = await sdk_call(executor, _locked_cancel, exchange, coin, oid, source)
            if cancel_result_ok(last):
                logger.info(f"✅ {order_description} cancelled (or already gone): oid={oid}")
                return True
            logger.warning(f"⚠️ {order_description} cancel not confirmed (attempt {attempt}/{MAX_RETRIES}): {str(last)[:200]}")
        except Exception as e:
            last = e
            logger.warning(f"⚠️ {order_description} cancel raised (attempt {attempt}/{MAX_RETRIES}): {str(e)[:200]}")
        if attempt < MAX_RETRIES:
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, MAX_BACKOFF)
    logger.error(f"❌ Failed to cancel {order_description} oid={oid} after {MAX_RETRIES} attempts: {str(last)[:200]}")
    return False


async def _notify_unexpected_status(kind: str, coin: str, statuses, user_email: str, user_api_key: str):
    """C43: alarm an 'ok' envelope with unexpected statuses. Its outcome is unknown: looked up, never assumed."""
    logger.warning(f"⚠️ HL_UNEXPECTED_STATUS {kind} {coin}: {statuses}")
    mode = follower_guard.guardian_mode(('off', 'shadow', 'enforce'))
    if kind == "Entry":
        handling = "Not re-sent: looked up on Hyperliquid by its client order id and the position"
    elif mode == "enforce":
        handling = ("Looked up on Hyperliquid by its client order id and sent again if it is not there; "
                    "GUARDIAN_MODE=enforce: the guardian's next full pass (within about 4 min) re-places a missing leg")
    else:
        handling = (f"Looked up on Hyperliquid by its client order id and sent again if it is not there; "
                    f"GUARDIAN_MODE={mode}: nothing re-places a leg that goes missing later - check the account")
    await notify_admin(
        title=f"HL_UNEXPECTED_STATUS: {kind} returned ok with unexpected statuses (HL)",
        details={
            "User": user_email,
            "API Key": user_api_key[:20] + "..." if len(user_api_key) > 20 else user_api_key,
            "Coin": coin,
            "Statuses": str(statuses)[:500],
            "Handling": handling,
        },
        level="warning"
    )


_BACKGROUND_TASKS = set()   # strong references: the event loop keeps only weak ones to running tasks


def _spawn_background(coro):
    """CA-B8-5: run a notification coroutine without awaiting it (fire-and-forget); a failure is only logged."""
    task = asyncio.create_task(coro)
    _BACKGROUND_TASKS.add(task)
    task.add_done_callback(_background_done)
    return task


def _background_done(task):
    _BACKGROUND_TASKS.discard(task)
    if not task.cancelled() and task.exception() is not None:
        logger.error(f"❌ Background notification failed: {task.exception()!r}")


# ==================== CRITICAL FAILURE NOTIFICATIONS ====================


async def notify_entry_failed(
    user_email: str, user_api_key: str, coin: str, side: str, quantity: float, error: str
):
    """Notify admin when entry order fails."""
    await notify_admin(
        title="🚨 CRITICAL: Entry Order Failed (HL)",
        details={
            "Severity": "HIGH - Position NOT opened",
            "User": user_email,
            "API Key": user_api_key[:20] + "...",
            "Coin": coin, "Side": side, "Quantity": quantity,
            "Error": error[:500],
            "Action Required": "Check user account manually on Hyperliquid",
        },
        level="error"
    )


async def notify_bracket_incomplete(
    user_email: str, user_api_key: str, coin: str, entry_order_id: str,
    tp_placed: bool, sl_placed: bool, error: str, close_verified: Optional[bool] = None
):
    """Notify admin when TP/SL fails. QC voice-8: the severity and the action follow the emergency close's outcome
    (close_verified): after a verified-flat close nothing may be placed by hand (a reduce-only order resting on a
    flat HL account blocks every later signal for this customer through dedup CHECK 2)."""
    if close_verified:
        title, level = "Bracket Order Incomplete - position closed at market (HL)", "warning"
        severity = "RESOLVED - the position was closed at market and verified flat"
        action = "Nothing to do - do NOT place orders manually (a resting order blocks this customer's next signals)"
    elif close_verified is False:
        title, level = "🚨 DANGER: Bracket Order Incomplete (HL)", "error"
        severity = ("CRITICAL - Position open under its SL, TP missing, emergency close FAILED" if sl_placed
                    else "CRITICAL - Position UNPROTECTED (no SL), emergency close FAILED")
        action = ("A needs_recovery row is being written (see the NEEDS_RECOVERY e-mail); the guardian recovery lane "
                  "acts on it within about 30 s. Check the account now")
    else:
        title, level = "🚨 DANGER: Bracket Order Incomplete (HL)", "error"
        severity = "CRITICAL - Position may be UNPROTECTED" if not sl_placed else "CRITICAL - TP missing"
        action = "Check the account on Hyperliquid now"
    await notify_admin(
        title=title,
        details={
            "Severity": severity,
            "User": user_email,
            "API Key": user_api_key[:20] + "...",
            "Coin": coin, "Entry Order": entry_order_id,
            "TP Placed": "✅ Yes" if tp_placed else "❌ NO",
            "SL Placed": "✅ Yes" if sl_placed else "❌ NO",
            "Error": error[:500],
            "Action Required": action,
        },
        level=level
    )


async def notify_signal_invalid(signal_id, symbol, action, missing_fields, reason):
    """Notify admin when signal is missing SL/TP."""
    await notify_admin(
        title="🚫 SIGNAL REJECTED - Missing SL/TP (HL)",
        details={
            "Signal ID": signal_id or "unknown", "Symbol": symbol or "unknown",
            "Action": action or "unknown",
            "Missing Fields": ", ".join(missing_fields) if missing_fields else "none",
            "Reason": reason, "Impact": "Trade NOT executed for ANY user",
        },
        level="error"
    )


async def notify_signal_invalid_values(signal_id, symbol, action, entry_price, stop_loss, take_profit, reason):
    """Notify admin when signal has invalid SL/TP values."""
    await notify_admin(
        title="🚫 SIGNAL REJECTED - Invalid SL/TP Values (HL)",
        details={
            "Signal ID": signal_id or "unknown", "Symbol": symbol or "unknown",
            "Action": action or "unknown", "Entry Price": entry_price,
            "Stop Loss": stop_loss, "Take Profit": take_profit, "Reason": reason,
        },
        level="error"
    )


async def notify_critical_error(error_type, error, location=None, user_api_key=None, context=None):
    """Notify admin for any critical/unhandled error."""
    details = {
        "Error Type": error_type,
        "Error": str(error)[:500],
        "Severity": "CRITICAL - Requires investigation",
    }
    if location:
        details["Location"] = location
    if user_api_key:
        details["User API Key"] = user_api_key[:20] + "..."
    if context:
        for k, v in list(context.items())[:5]:
            details[k] = str(v)[:200]
    
    await notify_admin(title=f"🚨 CRITICAL ERROR: {error_type} (HL)", details=details, level="error")


async def notify_security_alert(alert_type, details_dict=None, ip_address=None, user_agent=None):
    """Notify admin of potential security threats (SQL injection, etc)."""
    details = {
        "Alert Type": alert_type,
        "Severity": "🔴 SECURITY - Potential attack detected",
    }
    if ip_address:
        details["IP Address"] = ip_address
    if user_agent:
        details["User Agent"] = str(user_agent)[:200]
    if details_dict:
        for k, v in list(details_dict.items())[:5]:
            details[k] = str(v)[:200]

    await notify_admin(title=f"🛡️ SECURITY ALERT: {alert_type} (HL)", details=details, level="error")


async def notify_api_failure(service, endpoint, error, status_code=None, user_api_key=None, impact="Operation skipped"):
    """Notify admin when external API fails."""
    details = {"Service": service, "Endpoint": endpoint[:100], "Error": str(error)[:500], "Impact": impact}
    if status_code: details["Status Code"] = status_code
    if user_api_key: details["User API Key"] = user_api_key[:20] + "..."
    await notify_admin(title=f"🔌 API FAILURE: {service} (HL)", details=details, level="error")


async def notify_database_error(operation, error, table=None, user_api_key=None, query_snippet=None):
    """Notify admin when database operation fails."""
    details = {"Operation": operation, "Error": str(error)[:500], "Impact": "Data may not be saved"}
    if table: details["Table"] = table
    if user_api_key: details["User API Key"] = user_api_key[:20] + "..."
    if query_snippet: details["Query"] = query_snippet[:200]
    await notify_admin(title=f"🗄️ DATABASE ERROR: {operation} (HL)", details=details, level="error")
