"""hl_hold_size: the size and leverage of the BNB hold on Hyperliquid (wave 3, spec 3.2).

Pure: no DB, no exchange calls, Decimal only, never raises. Anything unknown means no entry. hold_guard.size_hold is
not used here (its 2.5% maintenance and 1.5x margin factor are Kraken rules); only hold_guard.size_scale() is.

    q = min(eq x r_b / (P - stop), eq x n2 / P) x HOLD_SIZE_SCALE,  P = the HL mark
    then cut to: 0.995 x first margin tier, 5% of the 24 h volume less what this offer already used, free x leverage,
    and the two-stop check (cross margin); floored to the lot and every limit checked again.

HOLD_INPUT_UNREADABLE is the only reason a caller may retry. `free` already carries the 0.95 factor
(hosted_trading_loop.get_user_equity). HOLD_VOLUME_CAP and the other cut names also appear in HoldSize.cuts when a
cap only shrank an accepted size.
"""
from dataclasses import dataclass
from decimal import ROUND_CEILING, ROUND_FLOOR, Context, Decimal, localcontext

import hold_guard

HOLD_COIN = 'BNB'

HOLD_OK = 'HOLD_OK'
HOLD_INPUT_UNREADABLE = 'HOLD_INPUT_UNREADABLE'
HOLD_MARK_NEAR_STOP = 'HOLD_MARK_NEAR_STOP'
HOLD_STOP_TOO_WIDE = 'HOLD_STOP_TOO_WIDE'
HOLD_VOLUME_CAP = 'HOLD_VOLUME_CAP'
HOLD_MARGIN_SKIP = 'HOLD_MARGIN_SKIP'
HOLD_MARGIN_STRESS = 'HOLD_MARGIN_STRESS'
HOLD_SIZE_ZERO = 'HOLD_SIZE_ZERO'
_TIER_CUT = 'HOLD_TIER_CAP'                         # a name in `cuts` only, not an alarm code

MAX_LEVERAGE = 10
LIQ_BUFFER = Decimal('0.8')                         # stop + maintenance + funding sit inside 80% of liquidation
FUNDING_ALLOW = Decimal('0.02')
MIN_STOP_DISTANCE = Decimal('1.01')
TIER_SAFETY = Decimal('0.995')                      # the tier's lower bound already belongs to the next tier
VOLUME_FRACTION = Decimal('0.05')
STRESS_FACTOR = Decimal('1.25')
MIN_NOTIONAL = Decimal(10)

_DOWN = Context(prec=50, rounding=ROUND_FLOOR)      # sizes round down
_UP = Context(prec=50, rounding=ROUND_CEILING)      # maintenance rounds up


@dataclass(frozen=True)
class Leg:
    qty: Decimal
    mark: Decimal
    stop: Decimal
    side: int                                       # 1 long, -1 short
    tiers: tuple                                    # as coin_tiers returns them


@dataclass(frozen=True)
class HoldSize:
    qty: Decimal = None                             # None = refused
    leverage: int = None
    reason: str = HOLD_OK
    cuts: tuple = ()

    @property
    def ok(self):
        return self.qty is not None and self.reason == HOLD_OK


def _num(v):
    """A finite Decimal of a sane magnitude from a str / int / float / Decimal (never bool), else None."""
    try:
        if isinstance(v, bool) or not isinstance(v, (str, int, float, Decimal)):
            return None
        d = Decimal(float.__repr__(v)) if isinstance(v, float) else Decimal(v)
        return d if d.is_finite() and (d == 0 or -18 <= d.adjusted() <= 18) else None
    except Exception:  # noqa: BLE001
        return None


def _is_int(v, lowest):
    return isinstance(v, int) and not isinstance(v, bool) and lowest <= v <= 1000


def _tiers_ok(tiers):
    """((lowerBound, maxLeverage), ...): from 0, ascending, leverage never rising."""
    if not isinstance(tiers, (tuple, list)) or not tiers:
        return False
    for i, tier in enumerate(tiers):
        if not isinstance(tier, (tuple, list)) or len(tier) != 2:
            return False
        low, lev = tier
        if not isinstance(low, Decimal) or not low.is_finite() or not _is_int(lev, 1):
            return False
        if i == 0 and low != 0:
            return False
        if i and (low <= tiers[i - 1][0] or lev > tiers[i - 1][1]):
            return False
    return True


def coin_tiers(meta, coin):
    """(tiers, max_leverage, sz_decimals) of one coin from a raw `meta` reply, or None. The coin's marginTableId picks
    the table. No id, or an unlisted id under 50, is one tier at maxLeverage; any other unlisted id is None."""
    try:
        asset = next(a for a in meta['universe'] if a.get('name') == coin)
        max_lev, sz = asset['maxLeverage'], asset['szDecimals']
        if not _is_int(max_lev, 1) or not _is_int(sz, 0) or sz > 8:
            return None
        tid = asset.get('marginTableId')
        if tid is not None and not _is_int(tid, 0):
            return None
        table = None
        if tid is not None:
            table = next((entry[1] for entry in meta.get('marginTables') or [] if entry[0] == tid), None)
        if table is not None:
            tiers = tuple((_num(t['lowerBound']), t['maxLeverage']) for t in table['marginTiers'])
        elif tid is None or tid < 50:
            tiers = ((Decimal(0), max_lev),)
        else:
            return None
        return (tiers, max_lev, sz) if _tiers_ok(tiers) else None
    except Exception:  # noqa: BLE001
        return None


def maintenance(tiers, notional):
    """notional x rate - deduction at the notional's own tier, rate = 1 / (2 x the tier's max leverage); the
    deduction keeps the figure continuous at every tier line. None when anything is unreadable."""
    n = _num(notional)
    if n is None or n < 0 or not _tiers_ok(tiers):
        return None
    try:
        with localcontext(_UP):
            total = Decimal(0)
            for i, (low, lev) in enumerate(tiers):
                if n <= low:
                    break
                high = min(n, tiers[i + 1][0]) if i + 1 < len(tiers) else n
                total += (high - low) / (2 * lev)          # the same figure as rate x notional - deduction
            return total
    except Exception:  # noqa: BLE001
        return None


def _stress(legs):
    """(loss if every stop is hit, total maintenance margin there), or None when a leg is unreadable."""
    if not isinstance(legs, (list, tuple)):
        return None
    loss = margin = Decimal(0)
    for leg in legs:
        if not isinstance(leg, Leg):
            return None
        qty, mark, stop, side = _num(leg.qty), _num(leg.mark), _num(leg.stop), leg.side
        if qty is None or mark is None or stop is None or qty < 0 or mark <= 0 or stop <= 0:
            return None
        if type(side) is not int or side not in (1, -1):
            return None
        m = maintenance(leg.tiers, qty * max(mark, stop))
        if m is None:
            return None
        loss += qty * max(Decimal(0), side * (mark - stop))
        margin += m
    return loss, margin


def two_stop_ok(equity, legs):
    """After BOTH stops are hit, equity >= 1.25 x total maintenance margin (cross margin). Unknown = False."""
    try:
        eq = _num(equity)
        with localcontext(_DOWN):
            stressed = _stress(legs)
            if eq is None or eq <= 0 or stressed is None:
                return False
            loss, margin = stressed
            return eq - loss >= STRESS_FACTOR * margin
    except Exception:  # noqa: BLE001
        return False


def size(equity, free, mark, stop, r_b, n2, meta, day_volume, used_qty, other_legs, scale=None):
    """HoldSize for one follower. `meta` is the raw meta reply (BNB is read from it), `day_volume` the coin's 24 h
    notional, `used_qty` the BNB other customers of this offer already took, `other_legs` this customer's other
    positions with their stops ([] = none)."""
    try:
        with localcontext(_DOWN):
            return _size(equity, free, mark, stop, r_b, n2, meta, day_volume, used_qty, other_legs, scale)
    except Exception:  # noqa: BLE001 -- never raises: unknown means no entry
        return HoldSize(reason=HOLD_INPUT_UNREADABLE)


def _size(equity, free, mark, stop, r_b, n2, meta, day_volume, used_qty, other_legs, scale):
    eq, fr, p, st, rb, nn, vol, used = (_num(x) for x in (equity, free, mark, stop, r_b, n2, day_volume, used_qty))
    sc = hold_guard.size_scale() if scale is None else _num(scale)
    info = coin_tiers(meta, HOLD_COIN)
    stressed = _stress(other_legs)
    if None in (eq, fr, p, st, rb, nn, vol, used, sc, info, stressed) or p <= 0 or st <= 0 or fr < 0 or used < 0:
        return HoldSize(reason=HOLD_INPUT_UNREADABLE)
    tiers, max_lev, sz = info
    if p <= st * MIN_STOP_DISTANCE:
        return HoldSize(reason=HOLD_MARK_NEAR_STOP)
    top = tiers[0][1]                                   # the caps keep the hold inside the first tier
    # floor(0.8 / (d + 1/(2 top) + 0.02)) with both sides x 2 top x P, so that nothing is rounded before the floor
    liq_lev = (LIQ_BUFFER * 2 * top * p) / (2 * top * (p - st) + p + FUNDING_ALLOW * 2 * top * p)
    lev = min(MAX_LEVERAGE, max_lev, top, int(liq_lev.to_integral_value(rounding=ROUND_FLOOR)))
    if lev < 1:
        return HoldSize(reason=HOLD_STOP_TOO_WIDE)
    sc = min(sc, Decimal(1))
    if eq <= 0 or rb <= 0 or nn <= 0 or sc <= 0:
        return HoldSize(reason=HOLD_SIZE_ZERO)

    q = min(eq * rb * sc / (p - st), eq * nn * sc / p)
    cuts = ['HOLD_SIZE_SCALE: x %s' % sc] if sc < 1 else []
    limited_by = HOLD_SIZE_ZERO                         # the reason if nothing tradable is left
    caps = [(HOLD_VOLUME_CAP, HOLD_VOLUME_CAP, VOLUME_FRACTION * vol / p - used),
            (HOLD_MARGIN_SKIP, HOLD_MARGIN_SKIP, fr * lev / p)]
    if len(tiers) > 1:
        caps.insert(0, (_TIER_CUT, HOLD_SIZE_ZERO, TIER_SAFETY * tiers[1][0] / p))
    for name, reason, cap in caps:
        if cap < q:
            cuts.append('%s: %.8f -> %.8f' % (name, q, max(cap, Decimal(0))))
            q, limited_by = cap, reason

    lot = Decimal(1).scaleb(-sz)

    def floor_lot(x):
        return (max(x, Decimal(0)) / lot).to_integral_value(rounding=ROUND_FLOOR) * lot

    q = floor_lot(q)
    other_loss, other_margin = stressed
    stop_loss_per_unit = p - st

    def both_stops_ok(qty):
        return eq - other_loss - qty * stop_loss_per_unit >= STRESS_FACTOR * (other_margin + maintenance(tiers, qty * p))

    if not both_stops_ok(q):
        # solved at the first tier's rate (1 / (2 top), x 2 top on both sides); rechecked below at the real tiers
        room = (eq - other_loss - STRESS_FACTOR * other_margin) * 2 * top
        fit = min(q, floor_lot(room / (stop_loss_per_unit * 2 * top + STRESS_FACTOR * p)))
        cuts.append('%s: %.8f -> %.8f' % (HOLD_MARGIN_STRESS, q, fit))
        q, limited_by = fit, HOLD_MARGIN_STRESS

    # the $10 minimum is asked of the stop order too (the smaller notional): no entry whose stop could be refused
    if q <= 0 or q * st < MIN_NOTIONAL:
        return HoldSize(reason=limited_by, cuts=tuple(cuts))

    # every limit again, on the final quantity, by multiplication only
    checks = (
        (HOLD_SIZE_ZERO, q * stop_loss_per_unit <= eq * rb * sc and q * p <= eq * nn * sc),
        (HOLD_SIZE_ZERO, len(tiers) == 1 or q * p <= TIER_SAFETY * tiers[1][0]),
        (HOLD_VOLUME_CAP, (q + used) * p <= VOLUME_FRACTION * vol),
        (HOLD_MARGIN_SKIP, q * p <= fr * lev),
        (HOLD_STOP_TOO_WIDE, q * p >= lev * (q * stop_loss_per_unit + maintenance(tiers, q * p))),
        (HOLD_MARGIN_STRESS, both_stops_ok(q)),
    )
    for reason, ok in checks:
        if not ok:
            return HoldSize(reason=reason, cuts=tuple(cuts))
    return HoldSize(qty=q.quantize(lot), leverage=lev, reason=HOLD_OK, cuts=tuple(cuts))
