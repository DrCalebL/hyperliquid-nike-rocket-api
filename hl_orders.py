"""
hl_orders - client order ids, one-shot submit and resolve for Hyperliquid (parity spec 2026-12-22, 1.1 / 1.2)
==============================================================================================================
No database code. Every function here is synchronous and may block for seconds: call it from a thread, never on
the event loop. Charges hl_rate itself (callers must not charge these calls a second time).

- cloid (16 bytes): service tag 4, version 1, leg 1, open_positions.id 4, sequence 6. Never reuse one for a new
  attempt: entry-path legs use sequence 1..3, guardian orders next_sequence() (epoch ms).
- submit(): one order() call, never a re-send. UNKNOWN is the default for anything not proven.
- resolve(): orderStatus by cloid. ABSENT only after two 'unknownOid' answers at least 1 s apart, both sent later
  than expiry + 5 s. A failed or malformed read is UNKNOWN, never ABSENT.
- The SDK signs an action with Exchange.expires_after and reads it AGAIN when posting: every other action on an
  Exchange that submit() uses (cancel, update_leverage, order) must hold exchange_lock(exchange), or it can be
  signed with one value and sent with another (refused by HL).
"""
import inspect
import itertools
import logging
import threading
import time
import weakref
from dataclasses import dataclass
from enum import Enum, IntEnum
from typing import Any, Callable, List, NamedTuple, Optional

import hl_rate

logger = logging.getLogger('HL_ORDERS')

SERVICE_TAG = b'NRHL'
CLOID_VERSION = 1
EXPIRES_IN_MS = 15_000          # an order that reaches HL later than this is refused
ABSENT_AFTER_EXPIRY_MS = 5_000
ABSENT_GAP_S = 1.0
FILLS_BEFORE_ORDER_MS = 60_000  # read fills from a little before the order's own timestamp
FILLS_PAGE = 2000               # HL's cap per user_fills_by_time answer
FILLS_MAX_PAGES = 5
W_ORDER_STATUS = 2


class Leg(IntEnum):
    ENTRY = 1
    SL = 2
    TP = 3
    CLOSE = 4


class Outcome(str, Enum):
    FILLED = 'filled'
    RESTING = 'resting'
    REJECTED = 'rejected'       # proven: nothing was accepted
    UNKNOWN = 'unknown'         # may or may not rest / have filled: resolve(), never re-send blindly


class State(str, Enum):
    KNOWN = 'known'             # HL has the order and its fills were read
    ABSENT = 'absent'           # proven never landed
    UNKNOWN = 'unknown'


class CloidParts(NamedTuple):
    leg: Leg
    position_id: int
    sequence: int


@dataclass(frozen=True)
class SubmitResult:
    outcome: Outcome
    cloid: str
    expires_at_ms: int
    oid: Optional[int] = None
    filled_sz: Optional[float] = None   # FILLED only; None when the reply carried no readable totalSz
    avg_px: Optional[float] = None
    error: Optional[str] = None
    response: Any = None


@dataclass(frozen=True)
class Resolution:
    state: State
    oid: Optional[int] = None           # set whenever HL answered with the order, also if the fills read failed
    status: Optional[str] = None        # HL's order status: 'open', 'filled', 'canceled', 'triggered', 'rejected', ...
    filled_sz: Optional[float] = None   # KNOWN only: summed from the fills with this oid
    avg_px: Optional[float] = None
    unknown_oid: bool = False           # HL answered 'unknownOid' but that is not yet (or cannot be) proof of ABSENT


# ---------------------------------------------------------------- cloid
def make_cloid(leg: Leg, position_id: int, sequence: int) -> str:
    """'0x' + 32 hex characters. ValueError when a value does not fit its field."""
    leg = Leg(leg)
    if not 0 <= position_id < 2 ** 32 or not 0 <= sequence < 2 ** 48:
        raise ValueError('cloid field out of range: position_id=%r sequence=%r' % (position_id, sequence))
    return '0x' + (SERVICE_TAG + bytes((CLOID_VERSION, leg)) + position_id.to_bytes(4, 'big')
                   + sequence.to_bytes(6, 'big')).hex()


def parse_cloid(raw) -> Optional[CloidParts]:
    """The parts of one of OUR cloids, else None (null, malformed or somebody else's)."""
    if not isinstance(raw, str) or len(raw) != 34 or not raw.startswith('0x'):
        return None
    try:
        data = bytes.fromhex(raw[2:])
        if len(data) != 16 or data[:4] != SERVICE_TAG or data[4] != CLOID_VERSION:
            return None
        return CloidParts(Leg(data[5]), int.from_bytes(data[6:10], 'big'), int.from_bytes(data[10:], 'big'))
    except ValueError:
        return None


_seq_lock = threading.Lock()
_last_sequence = 0


def next_sequence(clock: Callable[[], float] = time.time) -> int:
    """Epoch milliseconds, strictly increasing within this process (for orders whose cloid is never rebuilt)."""
    global _last_sequence
    with _seq_lock:
        _last_sequence = max(int(clock() * 1000), _last_sequence + 1)
        return _last_sequence


def _sdk_cloid(raw: str):
    from hyperliquid.utils.types import Cloid   # late: this module imports without the SDK
    return Cloid.from_str(raw)


# ---------------------------------------------------------------- the per-Exchange lock
_locks_guard = threading.Lock()
_locks = weakref.WeakKeyDictionary()


def exchange_lock(exchange):
    """The one lock of an SDK Exchange; a wrapper that keeps it in `_ex` (the close path's meter) shares it."""
    while '_ex' in getattr(exchange, '__dict__', {}):
        exchange = exchange.__dict__['_ex']
    with _locks_guard:
        lock = _locks.get(exchange)
        if lock is None:
            lock = _locks[exchange] = threading.Lock()
        return lock


# ---------------------------------------------------------------- submit
def _definitive(exc) -> bool:
    """An HTTP 4xx ClientError other than 408 / 499 is answered before matching (order_utils.definitive_rejection)."""
    code = getattr(exc, 'status_code', None)
    return type(exc).__name__ == 'ClientError' and type(code) is int and 400 <= code < 500 and code not in (408, 499)


def _num(value) -> Optional[float]:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _classify(reply, cloid, expires_at_ms) -> SubmitResult:
    def result(outcome, **kw):
        return SubmitResult(outcome, cloid, expires_at_ms, response=reply, **kw)

    if not isinstance(reply, dict):
        return result(Outcome.UNKNOWN, error=str(reply)[:300])
    if reply.get('status') == 'err':
        return result(Outcome.REJECTED, error=str(reply.get('response'))[:300])
    try:
        st = reply['response']['data']['statuses'][0] if reply.get('status') == 'ok' else None
    except (KeyError, IndexError, TypeError):
        st = None
    if isinstance(st, dict):
        if 'error' in st:
            return result(Outcome.REJECTED, error=str(st['error'])[:300])
        filled, resting = st.get('filled'), st.get('resting')
        if isinstance(filled, dict) and type(filled.get('oid')) is int:
            return result(Outcome.FILLED, oid=filled['oid'], filled_sz=_num(filled.get('totalSz')),
                          avg_px=_num(filled.get('avgPx')))
        if isinstance(resting, dict) and type(resting.get('oid')) is int:
            return result(Outcome.RESTING, oid=resting['oid'])
    return result(Outcome.UNKNOWN, error=str(reply)[:300])


def submit(exchange, coin: str, is_buy: bool, sz: float, limit_px: float, order_type: dict, reduce_only: bool,
           cloid: str, *, clock: Callable[[], float] = time.time, source: str = 'trading') -> SubmitResult:
    """Send ONE order with `cloid`, expiring 15 s from now. Every Exception becomes REJECTED or UNKNOWN."""
    if parse_cloid(cloid) is None:
        raise ValueError('not one of our cloids: %r' % (cloid,))
    wire_cloid = _sdk_cloid(cloid)
    with exchange_lock(exchange):
        expires_at_ms = int(clock() * 1000) + EXPIRES_IN_MS
        try:
            exchange.set_expires_after(expires_at_ms)
            hl_rate.charge(hl_rate.W_ACTION, source)
            reply = exchange.order(coin, is_buy, sz, limit_px, order_type, reduce_only, cloid=wire_cloid)
        except Exception as e:
            outcome = Outcome.REJECTED if _definitive(e) else Outcome.UNKNOWN
            return SubmitResult(outcome, cloid, expires_at_ms, error=repr(e)[:300])
        finally:
            exchange.set_expires_after(None)   # a stale value would refuse later cancels
    return _classify(reply, cloid, expires_at_ms)


def cancel_by_cloid(exchange, coin: str, cloid: str, *, source: str = 'trading'):
    """The SDK's raw cancel_by_cloid reply (its exceptions pass through), under the Exchange's lock."""
    wire_cloid = _sdk_cloid(cloid)
    with exchange_lock(exchange):
        hl_rate.charge(hl_rate.W_ACTION, source)
        return exchange.cancel_by_cloid(coin, wire_cloid)


# ---------------------------------------------------------------- resolve
class _Order(NamedTuple):
    oid: int
    status: str
    orig_sz: float
    sz: float
    timestamp: int


_UNKNOWN_OID = 'unknownOid'


def _read_status(info, wallet, cloid, source):
    """_Order, _UNKNOWN_OID, or None for a failed / malformed / foreign answer."""
    try:
        hl_rate.charge(W_ORDER_STATUS, source)
        reply = info.query_order_by_cloid(wallet, _sdk_cloid(cloid))
        if reply.get('status') == _UNKNOWN_OID:
            return _UNKNOWN_OID
        if reply.get('status') != 'order':
            raise ValueError('unexpected orderStatus reply: %s' % str(reply)[:200])
        order, status = reply['order']['order'], reply['order']['status']
        if 'cloid' in order and str(order['cloid']).lower() != cloid.lower():
            raise ValueError('orderStatus answered with another cloid: %r' % (order['cloid'],))
        if type(order['oid']) is not int or not isinstance(status, str):
            raise ValueError('unexpected orderStatus order: %s' % str(order)[:200])
        return _Order(order['oid'], status, float(order['origSz']), float(order['sz']), int(order['timestamp']))
    except Exception as e:
        logger.warning('orderStatus %s unreadable: %s', cloid, repr(e)[:300])
        return None


def _read_fills(info, wallet, oid, start_ms, source):
    """(size, average price) of the fills with `oid` since start_ms, or None when they could not all be read."""
    seen, size, notional = set(), 0.0, 0.0
    try:
        for _ in itertools.repeat(None, FILLS_MAX_PAGES):
            hl_rate.charge(hl_rate.W_USER_FILLS, source)
            rows = info.user_fills_by_time(wallet, start_ms)
            if not isinstance(rows, list):
                raise ValueError('unexpected fills reply: %s' % str(rows)[:200])
            hl_rate.charge(hl_rate.extra_fill_weight(rows), source)
            for row in rows:
                key = row.get('tid') or (row['time'], row['oid'], row['sz'], row['px'], row.get('hash'))
                if str(row['oid']) == str(oid) and key not in seen:
                    seen.add(key)
                    size += float(row['sz'])
                    notional += float(row['sz']) * float(row['px'])
            if len(rows) < FILLS_PAGE:
                return size, (notional / size if size else None)
            last = max(int(row['time']) for row in rows)
            if last <= start_ms:
                break
            start_ms = last
        raise ValueError('too many fills to read them all')
    except Exception as e:
        logger.warning('fills of oid %s unreadable: %s', oid, repr(e)[:300])
        return None


def resolve(info, wallet: str, cloid: str, expires_at_ms: Optional[int], *,
            clock: Callable[[], float] = time.time, sleep: Callable[[float], None] = time.sleep,
            source: str = 'trading') -> Resolution:
    """What became of the order with `cloid`. expires_at_ms is its expiry (SubmitResult.expires_at_ms, or a later
    bound a new process can prove); None = never ABSENT. Does not wait for the expiry: before expiry + 5 s an
    'unknownOid' returns at once as UNKNOWN with unknown_oid=True."""
    if parse_cloid(cloid) is None:
        return Resolution(State.UNKNOWN)

    def late_enough():
        return expires_at_ms is not None and clock() * 1000 > expires_at_ms + ABSENT_AFTER_EXPIRY_MS

    provable = late_enough()                       # judged before the question is sent
    order = _read_status(info, wallet, cloid, source)
    if order == _UNKNOWN_OID:
        if not provable:
            return Resolution(State.UNKNOWN, unknown_oid=True)
        sleep(ABSENT_GAP_S)
        order = _read_status(info, wallet, cloid, source)
        if order == _UNKNOWN_OID:
            return Resolution(State.ABSENT)
    if order is None:
        return Resolution(State.UNKNOWN)

    fills = _read_fills(info, wallet, order.oid, max(0, order.timestamp - FILLS_BEFORE_ORDER_MS), source)
    # an order that says (part of) it filled while no fill is listed yet: the fills lag, nothing is proven
    if fills is None or (fills[0] == 0 and (order.status == 'filled' or order.orig_sz - order.sz > 1e-9)):
        return Resolution(State.UNKNOWN, oid=order.oid, status=order.status)
    return Resolution(State.KNOWN, oid=order.oid, status=order.status, filled_sz=fills[0], avg_px=fills[1])


# ---------------------------------------------------------------- start-up SDK check (1.1)
_CTOR_PARAMS = ('meta', 'spot_meta', 'timeout')
_INFO_METHODS = ('query_order_by_oid', 'query_order_by_cloid', 'user_fills_by_time', 'user_role',
                 'query_user_abstraction_state')
_EXCHANGE_METHODS = ('order', 'cancel_by_cloid', 'set_expires_after')


def _params(fn):
    try:
        return inspect.signature(fn).parameters
    except (TypeError, ValueError):
        return {}


def missing_sdk_features(info_cls, exchange_cls) -> List[str]:
    """Names of the SDK features this service needs and the installed SDK lacks (empty = complete)."""
    missing = []
    for label, cls, methods in (('Info', info_cls, _INFO_METHODS), ('Exchange', exchange_cls, _EXCHANGE_METHODS)):
        params = _params(cls.__init__)
        missing += ['%s(%s=)' % (label, p) for p in _CTOR_PARAMS if p not in params]
        missing += ['%s.%s' % (label, m) for m in methods if not callable(getattr(cls, m, None))]
    if callable(getattr(exchange_cls, 'order', None)) and 'cloid' not in _params(exchange_cls.order):
        missing.append('Exchange.order(cloid=)')
    try:
        _sdk_cloid('0x' + '0' * 32)
    except Exception:
        missing.append('utils.types.Cloid')
    return missing
