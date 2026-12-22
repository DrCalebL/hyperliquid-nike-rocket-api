"""T5: sizing of the BNB hold on Hyperliquid (hl_hold_size.py). Limits are recomputed here with Fraction, without the
module's helpers."""
import random
from decimal import Decimal
from fractions import Fraction

import pytest

import hl_hold_size as hs

D = Decimal
BNB_TIERS = [(0, 10), (3_000_000, 5)]


@pytest.fixture(autouse=True)
def _no_scale_env(monkeypatch):
    monkeypatch.delenv('HOLD_SIZE_SCALE', raising=False)


def meta(tiers=BNB_TIERS, max_lev=10, sz=3, table_id=51, listed=True):
    asset = {'name': 'BNB', 'szDecimals': sz, 'maxLeverage': max_lev}
    if table_id is not None:
        asset['marginTableId'] = table_id
    tables = []
    if listed and table_id is not None:
        tables = [[table_id, {'description': 'x', 'marginTiers': [
            {'lowerBound': '%s.0' % lb, 'maxLeverage': lev} for lb, lev in tiers]}]]
    return {'universe': [{'name': 'ADA', 'szDecimals': 0, 'maxLeverage': 10}, asset], 'marginTables': tables}


def args(**kw):
    a = dict(equity=10000, free=9500, mark=650, stop=598, r_b='0.08', n2='1.5', meta=meta(),
             day_volume=200_000_000, used_qty=0, other_legs=[])
    a.update(kw)
    return a


def ada_leg(qty=10000, mark='1.0', stop='0.9', side=1):
    return hs.Leg(D(qty), D(mark), D(stop), side, ((D(0), 10),))


def refused(r, reason):
    assert (r.qty, r.reason) == (None, reason), r


# ---------------------------------------------------------------- tiers and maintenance
def test_coin_tiers_reads_the_table():
    assert hs.coin_tiers(meta(), 'BNB') == (((D(0), 10), (D(3000000), 5)), 10, 3)


@pytest.mark.parametrize('tid', [None, 10, 49])
def test_no_table_id_or_under_50_is_one_tier(tid):
    assert hs.coin_tiers(meta(table_id=tid, listed=False), 'BNB') == (((D(0), 10),), 10, 3)


@pytest.mark.parametrize('bad', [
    meta(listed=False), meta(table_id=50, listed=False), None, {}, meta(max_lev=True), meta(max_lev=0),
    meta(sz=None), meta(sz=True), meta(tiers=[]), meta(tiers=[(5, 10)]), meta(tiers=[(0, 10), (0, 5)]),
    meta(tiers=[(0, 5), (100, 10)]), meta(tiers=[(0, 0)]), meta(table_id='51'), meta(table_id=True)])
def test_coin_tiers_unreadable_is_none_and_refuses(bad):
    assert hs.coin_tiers(bad, 'BNB') is None
    refused(hs.size(**args(meta=bad)), hs.HOLD_INPUT_UNREADABLE)


def test_coin_absent_is_none():
    assert hs.coin_tiers(meta(), 'DOGE') is None


def test_maintenance_uses_the_notionals_own_tier_with_deduction():
    t = hs.coin_tiers(meta(), 'BNB')[0]
    assert hs.maintenance(t, 1_000_000) == D(50000)
    assert hs.maintenance(t, 3_000_000) == D(150000)          # continuous at the line
    assert hs.maintenance(t, 4_000_000) == D(250000)          # 4M x 10% - 150k, not 4M x 5% nor 4M x 10%
    for bad in (None, -1, float('nan'), True, 'x'):
        assert hs.maintenance(t, bad) is None
    assert hs.maintenance(None, 100) is None


# ---------------------------------------------------------------- leverage and the plain size
def test_worked_example():
    r = hs.size(**args())
    assert (r.qty, r.leverage, r.reason, r.cuts) == (D('15.384'), 5, hs.HOLD_OK, ())


@pytest.mark.parametrize('stop,lev', [('95', 6), ('88', 4)])
def test_leverage_by_stop_distance(stop, lev):
    assert hs.size(**args(mark=100, stop=stop)).leverage == lev


def test_leverage_is_capped_by_coin_and_tier():
    assert hs.size(**args(meta=meta(max_lev=3))).leverage == 3
    assert hs.size(**args(stop=643, meta=meta(tiers=[(0, 4)]))).leverage == 4       # stop alone would allow 5


def test_stop_too_wide():
    refused(hs.size(**args(mark=100, stop=20)), hs.HOLD_STOP_TOO_WIDE)


@pytest.mark.parametrize('stop', ['100', '99.5', '120', str(D(100) / D('1.01') + D('0.001'))])
def test_mark_near_or_below_stop(stop):
    refused(hs.size(**args(mark=100, stop=stop)), hs.HOLD_MARK_NEAR_STOP)


def test_n2_caps_the_size():
    r = hs.size(**args(n2='0.5'))
    assert r.qty == D('7.692')


def test_scale_from_env_never_sizes_up(monkeypatch):
    monkeypatch.setenv('HOLD_SIZE_SCALE', '0.5')
    assert hs.size(**args()).qty == D('7.692')
    monkeypatch.setenv('HOLD_SIZE_SCALE', '3')
    assert hs.size(**args()).qty == D('15.384')
    monkeypatch.setenv('HOLD_SIZE_SCALE', 'junk')
    refused(hs.size(**args()), hs.HOLD_SIZE_ZERO)


# ---------------------------------------------------------------- caps
def test_tier_line():
    r = hs.size(**args(equity=10_000_000, free=9_500_000))
    assert r.qty * 650 <= D('0.995') * 3_000_000 < (r.qty + D('0.001')) * 650
    assert any(c.startswith('HOLD_TIER_CAP') for c in r.cuts)


def test_volume_cap_and_used_qty():
    r = hs.size(**args(day_volume=130_000))                   # 5% = 6500 USD = 10 BNB
    assert r.qty == D(10) and any(c.startswith(hs.HOLD_VOLUME_CAP) for c in r.cuts)
    assert hs.size(**args(day_volume=130_000, used_qty=4)).qty == D(6)
    for used in (10, 11, '9.999'):
        refused(hs.size(**args(day_volume=130_000, used_qty=used)), hs.HOLD_VOLUME_CAP)


@pytest.mark.parametrize('vol', [0, -5])
def test_non_positive_volume_refuses(vol):
    refused(hs.size(**args(day_volume=vol)), hs.HOLD_VOLUME_CAP)


def test_free_margin_shrinks_and_skips():
    r = hs.size(**args(free=1000))                            # 1000 x 5 / 650
    assert r.qty == D('7.692') and any(c.startswith(hs.HOLD_MARGIN_SKIP) for c in r.cuts)
    refused(hs.size(**args(free=0)), hs.HOLD_MARGIN_SKIP)
    refused(hs.size(**args(free=1)), hs.HOLD_MARGIN_SKIP)     # 7.69 USD: under 10


def test_ten_dollar_floor_holds_for_the_stop_order_too():
    refused(hs.size(**args(equity=7, free=7)), hs.HOLD_SIZE_ZERO)
    r = hs.size(**args(equity=10000, free='2.1'))             # entry about 10.4 USD, stop order about 9.6 USD
    refused(r, hs.HOLD_MARGIN_SKIP)


def test_zero_equity_is_computed_not_unreadable():
    refused(hs.size(**args(equity=0)), hs.HOLD_SIZE_ZERO)
    refused(hs.size(**args(equity=-5)), hs.HOLD_SIZE_ZERO)


# ---------------------------------------------------------------- unreadable inputs
@pytest.mark.parametrize('bad', [None, float('nan'), float('inf'), True, False, '', 'abc', 'NaN', D('Infinity'),
                                 '1e999999999', [1]])
@pytest.mark.parametrize('name', ['equity', 'free', 'mark', 'stop', 'r_b', 'n2', 'day_volume', 'used_qty'])
def test_unreadable_number_refuses(name, bad):
    refused(hs.size(**args(**{name: bad})), hs.HOLD_INPUT_UNREADABLE)


@pytest.mark.parametrize('name,bad', [('mark', 0), ('stop', 0), ('mark', -1), ('used_qty', -1), ('free', -1),
                                      ('other_legs', None), ('other_legs', 'x'), ('other_legs', [None]),
                                      ('meta', None)])
def test_impossible_reading_refuses(name, bad):
    refused(hs.size(**args(**{name: bad})), hs.HOLD_INPUT_UNREADABLE)


@pytest.mark.parametrize('bad', [float('nan'), True, 'x'])
def test_unreadable_scale_argument(bad):
    refused(hs.size(**args(scale=bad)), hs.HOLD_INPUT_UNREADABLE)


BAD_LEGS = [dict(qty=None), dict(qty=D('NaN')), dict(qty=D(-1)), dict(mark=None), dict(mark=D(0)), dict(stop=None),
            dict(side=0), dict(side=True), dict(side=None), dict(tiers=None), dict(tiers=())]


@pytest.mark.parametrize('change', BAD_LEGS)
def test_unreadable_other_leg(change):
    good = dict(qty=D(1), mark=D(1), stop=D('0.9'), side=1, tiers=((D(0), 10),))
    leg = hs.Leg(**{**good, **change})
    assert hs.two_stop_ok(10000, [leg]) is False
    refused(hs.size(**args(other_legs=[leg])), hs.HOLD_INPUT_UNREADABLE)


# ---------------------------------------------------------------- two-stop check
def test_two_stop_thin_account():
    bnb = hs.Leg(D(10), D(100), D(90), 1, ((D(0), 10),))      # loss 100, maintenance 50
    assert hs.two_stop_ok('162.5', [bnb]) is True
    assert hs.two_stop_ok('162.4', [bnb]) is False
    assert hs.two_stop_ok(162, [bnb, ada_leg()]) is False
    for bad in (None, True, float('nan'), 0, -1):
        assert hs.two_stop_ok(bad, [bnb]) is False
    assert hs.two_stop_ok(1000, None) is False


def test_two_stop_ada_short():
    short = ada_leg(mark='1.0', stop='1.1', side=-1)          # loses 1000, maintenance on 11000 = 550
    assert hs.two_stop_ok('1687.5', [short]) is True
    assert hs.two_stop_ok('1687', [short]) is False


def test_two_stop_shrinks_beside_the_other_leg():
    leg = ada_leg(qty=60000, mark='1.0', stop='0.9')          # loses 6000, needs 3750: 250 left for the hold
    r = hs.size(**args(other_legs=[leg]))
    assert r.qty == D('2.699') and any(c.startswith(hs.HOLD_MARGIN_STRESS) for c in r.cuts)
    assert hs.two_stop_ok(10000, [leg, hs.Leg(r.qty, D(650), D(598), 1, hs.coin_tiers(meta(), 'BNB')[0])])


def test_two_stop_refuses_when_the_other_leg_takes_all():
    refused(hs.size(**args(other_legs=[ada_leg(qty=70000)])), hs.HOLD_MARGIN_STRESS)


def test_two_stop_other_leg_above_a_tier_line():
    leg = hs.Leg(D(4_000_000), D(1), D('0.99'), 1, ((D(0), 10), (D(3_000_000), 5)))
    # loss 40000, maintenance at 4M = 250000 (deduction applied): needs 352500
    assert hs.two_stop_ok(352500, [leg]) is True
    assert hs.two_stop_ok(352499, [leg]) is False


# ---------------------------------------------------------------- property
def F(x):
    return Fraction(str(x))


def band_maintenance(tiers, notional):
    """Each slice of the notional at its own band's rate: the same figure as rate x notional - deduction."""
    total = Fraction(0)
    for i, (lb, lev) in enumerate(tiers):
        hi = min(notional, F(tiers[i + 1][0])) if i + 1 < len(tiers) else notional
        if hi > F(lb):
            total += (hi - F(lb)) / (2 * lev)
    return total


def broken_limits(c, q, lev):
    P, stop, eq = F(c['mark']), F(c['stop']), F(c['equity'])
    lot = Fraction(1, 10 ** c['sz'])
    scale = F(c['scale'])
    loss = q * (P - stop)
    need = band_maintenance(c['tiers'], q * P)
    other_loss = sum((F(x.qty) * max(0, x.side * (F(x.mark) - F(x.stop))) for x in c['legs']), Fraction(0))
    other_need = sum((band_maintenance([(0, 10), (3_000_000, 5)], F(x.qty) * max(F(x.mark), F(x.stop)))
                      for x in c['legs']), Fraction(0))
    bad = []
    if q % lot:
        bad.append('lot')
    if loss > eq * F(c['r_b']) * scale:
        bad.append('risk')
    if q * P > eq * F(c['n2']) * scale:
        bad.append('n2')
    if len(c['tiers']) > 1 and q * P > Fraction(995, 1000) * c['tiers'][1][0]:
        bad.append('tier')
    if (q + F(c['used'])) * P > F(c['vol']) / 20:
        bad.append('volume')
    if q * P / lev > F(c['free']):
        bad.append('margin')
    if q * P / lev < loss + need:
        bad.append('locked')
    if eq - other_loss - loss < Fraction(5, 4) * (other_need + need):
        bad.append('two_stop')
    return bad


def test_property_every_accepted_size_is_inside_every_limit():
    rng = random.Random(20261222)
    accepted = shrunk = 0
    for _ in range(4000):
        mark = D(rng.randrange(1000, 200000)) / 100
        stop = (mark * (100 - D(rng.randrange(5, 450)) / 10) / 100).quantize(D('0.01'))
        equity = D(rng.choice([15, 200, 3000, 50000, 2_000_000, 40_000_000])) * D(rng.randrange(1, 300)) / 100
        tiers = rng.choice([BNB_TIERS, [(0, 10)], [(0, 10), (20000, 5)], [(0, 3)]])
        sz = rng.choice([0, 2, 3])
        legs = []
        if rng.random() < 0.7:
            lm = D(rng.randrange(20, 300)) / 100
            side = rng.choice([1, -1])
            ls = lm * (1 - side * D(rng.randrange(1, 30)) / 100)
            take = D(rng.randrange(0, 1600)) / 100
            if rng.random() < 0.5:        # a leg that leaves only a little for the hold: the two-stop check binds
                take = D(rng.randrange(60, 105)) / 100 / (abs(lm - ls) / lm + D('0.0625'))
            legs = [hs.Leg((equity * take / lm).quantize(D(1)), lm, ls, side,
                           ((D(0), 10), (D(3_000_000), 5)))]
        c = dict(mark=mark, stop=stop, equity=equity, free=equity * D(rng.randrange(0, 96)) / 100,
                 r_b=D(rng.randrange(1, 151)) / 1000, n2=D(rng.randrange(1, 400)) / 100, sz=sz, tiers=tiers,
                 vol=D(rng.choice([10_000, 1_000_000, 300_000_000])), used=D(rng.choice([0, 0, 1, 50])), legs=legs,
                 scale=rng.choice(['1', '0.5', '0.333']))
        r = hs.size(c['equity'], c['free'], mark, stop, c['r_b'], c['n2'], meta(tiers, sz=sz), c['vol'], c['used'],
                    legs, scale=c['scale'])
        assert r.reason != hs.HOLD_INPUT_UNREADABLE, (c, r)
        if r.qty is None:
            assert r.reason != hs.HOLD_OK
            continue
        accepted += 1
        shrunk += any(x.startswith(hs.HOLD_MARGIN_STRESS) for x in r.cuts)
        q, lev = F(r.qty), r.leverage
        d, mmr = (F(mark) - F(stop)) / F(mark), Fraction(1, 2 * tiers[0][1])
        assert r.reason == hs.HOLD_OK and F(mark) > F(stop) * Fraction(101, 100), (c, r)
        assert 1 <= lev <= min(10, tiers[0][1]) and lev * (d + mmr + Fraction(2, 100)) <= Fraction(8, 10), (c, r)
        assert lev == min(10, tiers[0][1]) or (lev + 1) * (d + mmr + Fraction(2, 100)) > Fraction(8, 10), (c, r)
        assert q > 0 and q * F(stop) >= 10, (c, r)
        assert broken_limits(c, q, lev) == [], (c, r)
        assert broken_limits(c, q + Fraction(1, 10 ** sz), lev) != [], ('needlessly small', c, r)
    assert accepted > 1000 and shrunk > 30, (accepted, shrunk)
