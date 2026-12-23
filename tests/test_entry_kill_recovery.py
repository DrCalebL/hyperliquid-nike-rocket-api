"""
An HL entry survives a process kill at any line (the pre-row, the guarded ack, entry proof, leg adoption).

The kill matrix records a clean run of one entry (every venue call, DB statement, BEGIN and COMMIT), then repeats it
once per recorded point, before and after its effect, with a BaseException there. A fresh guardian then takes over
the same DB and venue 15 minutes later. No kill point is listed by hand.
"""
import asyncio
import contextlib
import hashlib
import logging
import os
import time
import types
from contextlib import contextmanager
from datetime import datetime, timedelta

import pytest
from cryptography.fernet import Fernet

from tests.fakes import fake_hl, fake_pool
from tests.fakes.fake_close import CloseDB
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_pool import FakeDB, FakePool
from tests.test_master_close import arm, clog, monitor_row  # noqa: F401  (clog: pytest fixture)
from tests.test_position_monitor import MonitorDB

import bracket_guard as bg
import follower_guard
import hl_orders
import hl_rate
import hosted_trading_loop as htl
import order_utils
import position_guardian as pg
import position_monitor as pm

WALLET = '0x' + '%040x' % 7
ACTIVE = ('open', 'needs_recovery')
MODES = ('off', 'shadow', 'enforce')
SIDES = ('BUY', 'SELL')
LEVELS = {'BUY': (0.45, 0.55), 'SELL': (0.55, 0.45)}      # side -> (stop_loss, take_profit)


class Kill(BaseException):
    """The process dies here."""


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    follower_guard._inflight.clear()
    monkeypatch.setattr(order_utils, '_thread_sleep', lambda s: None)     # resolve()'s 1 s gap
    logging.disable(logging.CRITICAL)                      # thousands of runs: the alarm log lines are noise
    yield
    logging.disable(logging.NOTSET)
    follower_guard._inflight.clear()


@pytest.fixture
def db():
    return FakeDB()


# ================================================================ helpers
def make_user(db, encrypt, uid=7):
    u = db.users.get(uid) or db.add_user(uid, encrypt=encrypt)
    return {'id': uid, 'api_key': u['api_key'], 'email': u['email'],
            'hl_private_key_encrypted': u['hl_private_key_encrypted'], 'hl_wallet_address': u['hl_wallet_address']}


def make_signal(db, action='BUY', uid=7):
    sl, tp = LEVELS[action]
    s = db.add_signal('sig-%d' % (len(db.signals) + 1))
    d = db.add_delivery(uid, s['id'])
    return {'delivery_id': d['id'], 'signal_id': s['signal_id'], 'action': action, 'symbol': 'ADA/USDT',
            'entry_price': 0.5, 'stop_loss': sl, 'take_profit': tp, 'leverage': 5.0, 'risk_pct': 0.02}


def wallet_of(uid):
    return '0x' + '%040x' % uid


def rows(db, uid=None):
    return [r for r in db.positions.values() if uid is None or r['user_id'] == uid]


def active(db, uid=None):
    return [r for r in rows(db, uid) if r['status'] in ACTIVE]


def iocs(venue, uid=7):
    return [a for a in venue.order_calls() if a[0] == wallet_of(uid) and 'limit' in a[5] and not a[6]]


def exchange_calls(venue):
    return [(n, a) for t, n, a in venue.calls if t == 'exchange' and n in ('order', 'cancel')]


def venue_label(name, args):
    if name != 'order':
        return name
    kind = args[5]
    if 'trigger' in kind:
        return 'order:' + kind['trigger']['tpsl']
    return 'order:close' if args[6] else 'order:ioc'


def db_label(sql):
    return sql[:70]


@contextmanager
def tapped(db, venue, fn):
    """fn(when, 'db' | 'venue', label) before and after the effect of every statement and venue call."""
    real = venue.request

    def request(target, name, args):
        label = venue_label(name, args)
        fn('before', 'venue', label)
        try:
            return real(target, name, args)
        finally:
            fn('after', 'venue', label)

    venue.request = request
    db.hook = lambda when, kind, sql: fn(when, kind, db_label(sql))
    try:
        yield
    finally:
        venue.request = real
        db.hook = None


def guardian(db, venue, start=None):
    """(guardian, World): one clock for FakeDB NOW(), the guardian and the venue's fill times."""
    g = pg.HLPositionGuardian(FakePool(db))
    return g, fake_hl.World(g, db, venue, start=start or datetime(2026, 9, 28, 12, 0, 0))


def clock(db, venue, start=datetime(2026, 9, 28, 12, 0, 0)):
    return fake_hl.World(types.SimpleNamespace(), db, venue, start=start)


async def tick(g, mode, full=False):
    await g._lane_tick(mode)
    with hl_rate._lock:                                    # the meter runs on real time, the World does not:
        hl_rate._events.clear()                            # a full pass would otherwise wait out a real minute
    if full and mode == 'enforce':
        await g._pass(False, 0, g._clock() + 240.0)


async def run_monitor(db):
    """One round of the restarted process's position_monitor over the 'open' rows (only a MonitorDB serves it)."""
    if not isinstance(db, MonitorDB):
        return
    real, pm.cipher = pm.cipher, Fernet(os.environ['CREDENTIALS_ENCRYPTION_KEY'].encode())
    try:
        monitor = pm.PositionMonitor(FakePool(db))
        for r in [r for r in rows(db) if r['status'] == 'open']:
            u = db.users[r['user_id']]
            await monitor.check_position(dict(r, user_api_key=u['api_key'],
                                              hl_private_key_encrypted=u['hl_private_key_encrypted'],
                                              hl_wallet_address=u['hl_wallet_address']))
    finally:
        pm.cipher = real


async def recover(db, venue, mode, start, watch=None):
    """The restarted process: no in-flight token, a healthy venue, a fresh guardian (and monitor) 15 minutes
    later."""
    follower_guard._inflight.clear()
    venue._scripts.clear()
    with hl_rate._lock:                                    # a new process has an empty meter
        hl_rate._events.clear()
    g, world = guardian(db, venue, start)
    world.advance(900)
    try:
        for _ in range(8):
            await tick(g, mode, full=True)
            await run_monitor(db)
            if watch:
                watch()
            if not any(r['status'] == 'needs_recovery' for r in rows(db)):
                break
            world.advance(125)
    finally:
        g._pool.shutdown(wait=False)
    return world


def billing_problems(db, venue, was_active):
    """[] when a row recovery ended on a filled entry has exactly one trade, and nothing is billed twice or early."""
    filled = any(str(f['dir']).startswith('Open') for f in venue.acct(WALLET)['fills'])
    want = 0 if venue.szi(WALLET, 'ADA') != 0 else 1
    if len(db.trades) > 1 or (was_active and filled and len(db.trades) != want):
        return ['%d trades, wanted %d' % (len(db.trades), want)]
    return []


def end_state_problems(db, venue, side, mode=None):
    """[] when the account is flat with nothing left, or fully bracketed under one 'open' row (off / shadow restore
    on a resting SL alone, without placing a TP: parity P1)."""
    out = []
    szi, orders, live = venue.szi(WALLET, 'ADA'), venue.orders(WALLET), active(db)
    if len(iocs(venue)) > 1:
        out.append('%d entry IOCs' % len(iocs(venue)))
    if szi == 0:
        if orders:
            out.append('flat with resting orders %s' % [o['orderType'] for o in orders])
        if live:
            out.append('flat with active rows %s' % [(r['status'], r['entry_order_id']) for r in live])
        return out
    if (szi > 0) != (side == 'BUY'):
        out.append('position on the wrong side %s' % szi)
    exit_side = 'A' if side == 'BUY' else 'B'
    sl_px, tp_px = LEVELS[side]
    sls = [o for o in orders if o['orderType'].startswith('Stop')]
    tps = [o for o in orders if o['orderType'].startswith('Take Profit')]
    for name, legs, px in (('SL', sls, sl_px), ('TP', tps, tp_px)):
        if name == 'TP' and not legs and mode in ('off', 'shadow'):
            continue
        if len(legs) != 1:
            out.append('position %s with %d %s orders' % (szi, len(legs), name))
        elif not (legs[0]['reduceOnly'] and legs[0]['side'] == exit_side and float(legs[0]['triggerPx']) == px
                  and float(legs[0]['origSz']) >= abs(szi)):
            out.append('%s does not cover %s: %s' % (name, szi, legs[0]['origSz']))
    if [r['status'] for r in live] != ['open']:
        out.append('position with rows %s' % [(r['status'], r['entry_order_id']) for r in live])
    elif len(sls) == 1 and len(tps) == 1:
        r = live[0]
        if (r['sl_order_id'], r['tp_order_id']) != (str(sls[0]['oid']), str(tps[0]['oid'])):
            out.append('row leg ids %s/%s are not the resting ones' % (r['sl_order_id'], r['tp_order_id']))
        if str(r['entry_order_id']) in ('pending-entry', 'not-entered'):
            out.append('open row without an entry id: %s' % r['entry_order_id'])
    return out


# ---------------------------------------------------------------- failure-path venue scripts
def is_ioc(ot, ro):
    return 'limit' in ot and not ro


def reject(tpsl):
    return lambda a, c, b, sz, px, ot, ro: (fake_hl.err_status('rejected')
                                            if 'trigger' in ot and ot['trigger']['tpsl'] == tpsl else NotImplemented)


def close_fails(a, c, b, sz, px, ot, ro):
    return fake_hl.err_status('could not immediately match') if 'limit' in ot and ro else NotImplemented


def ioc_script(venue, fn):
    venue.script('order', lambda a, c, b, sz, px, ot, ro: fn(a, c, b, sz, px, ot, ro) if is_ioc(ot, ro)
                 else NotImplemented)


def no_total_sz(venue):
    def order(*args):
        oid = venue._default_order(*args)['response']['data']['statuses'][0]['filled']['oid']
        return fake_hl.ok_status({'resting': {'oid': oid}})
    ioc_script(venue, order)


def partial_fill(venue):
    ioc_script(venue, lambda a, c, b, sz, *rest: venue._default_order(a, c, b, float(sz // 2), *rest))   # whole lots


def raised_and_filled(venue):
    def order(*args):
        venue._default_order(*args)
        return TimeoutError('read timed out')
    ioc_script(venue, order)


def raised_not_filled(venue):
    ioc_script(venue, lambda *a: TimeoutError('read timed out'))


FAILURE_PATHS = {
    'no_total_sz': no_total_sz,
    'partial_fill': partial_fill,
    'sl_rejected': lambda venue: venue.script('order', reject('sl')),
    'tp_rejected': lambda venue: venue.script('order', reject('tp')),
    'ioc_raised_filled': raised_and_filled,
    'ioc_raised_not_filled': raised_not_filled,
}


async def one_trade(enc, side, scenario=None, kill_at=None):
    """One execute_trade on a fresh DB and venue. kill_at = index of the tape point that dies.
    Returns (db, venue, tape, world, problems seen while it ran)."""
    venue = fake_hl.VENUE = fake_hl.FakeVenue()
    with hl_rate._lock:
        hl_rate._events.clear()
    follower_guard._inflight.clear()
    db = MonitorDB()          # the monitor's statements too: recovery ends in a recorded trade (M6)
    user, signal = make_user(db, enc), make_signal(db, side)
    world = clock(db, venue)
    loop = htl.HostedTradingLoop(FakePool(db))
    if scenario:
        scenario(venue)
    tape, seen = [], []

    def point(when, kind, label):
        if len(active(db)) > 1:
            seen.append('two active rows at %s %s %s' % (when, kind, label))
        tape.append((when, kind, label))
        if len(tape) - 1 == kill_at:
            raise Kill()

    with tapped(db, venue, point):
        try:
            await loop.execute_trade(user, signal)
            if kill_at is not None:
                seen.append('the kill at %s was swallowed' % (tape[kill_at],))
        except Kill:
            pass
    return db, venue, tape, world, seen


async def matrix(enc, mode, side, scenario=None, only=None):
    """Kill at every point of a recorded clean run; [] when every case recovers."""
    clean = (await one_trade(enc, side, scenario))[2]
    points = [None] + [i for i in range(len(clean)) if only is None or only(clean, i)]
    bad = []
    for i in points:
        db, venue, tape, world, seen = await one_trade(enc, side, scenario, kill_at=i)

        def watch():
            if len(active(db)) > 1:
                seen.append('two active rows during recovery')

        was_active = bool(active(db))
        await recover(db, venue, mode, world.t, watch)
        problems = seen + end_state_problems(db, venue, side, mode) + billing_problems(db, venue, was_active)
        if problems:
            bad.append('%s %s kill=%s: %s' % (mode, side, 'none' if i is None else clean[i], problems))
    return bad, len(points)


def report(bad):
    assert not bad, '%d cases failed:\n%s' % (len(bad), '\n'.join(bad[:12]))


# ================================================================ the kill matrix
async def test_kill_matrix_normal_entry(creds, notes, fast_sleep, monkeypatch):
    enc = _cached(creds)
    bad, total = [], 0
    for mode in MODES:
        monkeypatch.setenv('GUARDIAN_MODE', mode)
        for side in SIDES:
            b, n = await matrix(enc, mode, side)
            bad, total = bad + b, total + n
    report(bad)
    assert total > 200                                     # the recorder really saw the entry's steps


@pytest.mark.parametrize('name', sorted(FAILURE_PATHS))
async def test_kill_matrix_failure_paths(name, creds, notes, fast_sleep, monkeypatch):
    enc = _cached(creds)
    bad = []
    for mode in MODES:
        monkeypatch.setenv('GUARDIAN_MODE', mode)
        for side in SIDES:
            bad += (await matrix(enc, mode, side, FAILURE_PATHS[name]))[0]
    report(bad)


def _cached(encrypt):
    """One ciphertext per private key: Fernet once, not once per matrix run."""
    cache = {}
    return lambda key: cache.get(key) or cache.setdefault(key, encrypt(key))


async def test_kill_with_a_bracket_smaller_than_the_position(creds, notes, fast_sleep, monkeypatch):
    """A5: the IOC reports half of what it filled, so SL and TP are half size; killed before the promotion. The
    lane adopts the short legs (they are ours) and must never call that 'open'."""
    def under_reported(venue):
        def order(a, c, b, sz, *rest):
            result = venue._default_order(a, c, b, sz, *rest)
            result['response']['data']['statuses'][0]['filled']['totalSz'] = str(sz / 2)
            return result
        ioc_script(venue, order)

    def before_promotion(tape, i):
        promote = next(k for k, p in enumerate(tape) if p[0] == 'after'    # 605d753 INSERTs the 'open' row
                       and ('hle:promote' in p[2] or p[2].startswith('INSERT INTO open_positions')))
        return i < promote

    enc = _cached(creds)
    bad = []
    for mode in MODES:
        monkeypatch.setenv('GUARDIAN_MODE', mode)
        for side in SIDES:
            clean = (await one_trade(enc, side, under_reported))[2]
            for i in [k for k in range(len(clean)) if before_promotion(clean, k)]:
                db, venue, tape, world, seen = await one_trade(enc, side, under_reported, kill_at=i)
                was_active = bool(active(db))
                await recover(db, venue, mode, world.t)
                problems = seen + end_state_problems(db, venue, side, mode) + billing_problems(db, venue, was_active)
                if problems:
                    bad.append('%s %s kill=%s: %s' % (mode, side, clean[i], problems))
    report(bad)


# ---------------------------------------------------------------- our client order ids (parity 1.12)
def our_legs(venue, row, *not_ours):
    """Give the resting reduce-only triggers (all but `not_ours`) this row's cloid: they are the service's."""
    for o in venue.orders(WALLET):
        if o['reduceOnly'] and o['isTrigger'] and not o['isPositionTpsl'] and o['oid'] not in not_ours:
            leg = hl_orders.Leg.TP if o['orderType'].startswith('Take Profit') else hl_orders.Leg.SL
            o['cloid'] = hl_orders.make_cloid(leg, row['id'], o['oid'])
    return row


def our_entry_fill(venue, row, sz, oid):
    """A fill of the row's first entry order, which HL also knows by its cloid."""
    venue.add_fill(WALLET, 'ADA', 'B', sz, 0.5, 'Open Long', venue.now_ms, oid)
    venue._record(oid, WALLET, 'ADA', True, sz, 0, 0.5, 'filled', hl_orders.make_cloid(hl_orders.Leg.ENTRY,
                                                                                       row['id'], 1))


# ---------------------------------------------------------------- A5: a short leg never restores a row to 'open'
def nr_row(db, **kw):
    fields = dict(user_id=7, status='needs_recovery', side='BUY', quantity=4000.0, target_sl=0.45,
                  target_tp=0.55, entry_order_id='pending-entry', entry_fill_price=None, opened_at=db.now(),
                  entry_cloids=True)
    fields.update(kw)
    return db.add_position(**fields)


def open_without_cover(db, venue):
    held = abs(venue.szi(WALLET, 'ADA'))
    stop = sum(float(o['origSz']) for o in venue.orders(WALLET) if o['orderType'] == 'Stop Market')
    return [r['id'] for r in rows(db) if r['status'] == 'open' and stop < held]


@pytest.mark.parametrize('mode', MODES)
async def test_short_legs_resting_never_restore_the_row_without_a_covering_sl(mode, db, venue, creds, notes,
                                                                             fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    nr_row(db)
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    venue.add_fill(WALLET, 'ADA', 'B', 4000.0, 0.5, 'Open Long', venue.now_ms, 555)
    venue.add_order(WALLET, 'ADA', 'A', 2000.0, 0.45, 'Stop Market')
    venue.add_order(WALLET, 'ADA', 'A', 2000.0, 0.55, 'Take Profit Limit')
    world.advance(200)
    for _ in range(4):
        await tick(g, mode)
        assert open_without_cover(db, venue) == []
        world.advance(30)
    g._pool.shutdown(wait=False)


async def test_position_growing_after_the_guardians_own_sl_never_restores_a_short_bracket(db, venue, creds, notes,
                                                                                        fast_sleep):
    """A5 with the guardian's own leg: it places an SL for 2000, then the rest of the same entry order shows up."""
    make_user(db, creds)
    g, world = guardian(db, venue)
    row = nr_row(db)
    venue.set_position(WALLET, 'ADA', 2000.0, 0.5)
    our_entry_fill(venue, row, 2000.0, 555)
    world.advance(200)
    await tick(g, 'enforce')
    assert [o['origSz'] for o in venue.orders(WALLET) if o['orderType'] == 'Stop Market'] == ['2000.0']
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    venue.add_fill(WALLET, 'ADA', 'B', 2000.0, 0.5, 'Open Long', venue.now_ms, 555)
    for _ in range(4):
        world.advance(30)
        await tick(g, 'enforce')
        assert open_without_cover(db, venue) == []
    # B1: held as needs_recovery with a critical alarm, then CONVERGES once the churn window has passed
    assert [r['status'] for r in rows(db)] == ['needs_recovery']
    assert db.errors('GUARDIAN_RECOVERY_SL_UNCOVERED')
    for _ in range(40):
        world.advance(250)
        await tick(g, 'enforce', full=True)
        assert open_without_cover(db, venue) == []
    g._pool.shutdown(wait=False)
    assert venue.szi(WALLET, 'ADA') == 4000.0 and end_state_problems(db, venue, 'BUY') == []


async def test_a_deferred_tp_still_restores_a_covered_row(db, venue, creds, notes, fast_sleep):
    """B1 gates on the SL only: a row kept needs_recovery for a TP would keep a master CLOSE deferred."""
    make_user(db, creds)
    g, world = guardian(db, venue)
    nr_row(db, entry_order_id='555')
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    venue.add_order(WALLET, 'ADA', 'A', 4000.0, 0.45, 'Stop Market')
    venue.script('order', reject('tp'))
    world.advance(200)
    for _ in range(2):
        await tick(g, 'enforce')
        world.advance(1)
    g._pool.shutdown(wait=False)
    assert [r['status'] for r in rows(db)] == ['open']


# ================================================================ claims: one entry per delivery and per user
def slow_equity(monkeypatch, loop, turns=60):
    """The other process gets this many turns between our dedup reads and our entry (two containers)."""
    real = loop.get_user_equity

    async def slow(info, wallet, mode):
        for _ in range(turns):
            await asyncio.sleep(0)
        return await real(info, wallet, mode)
    monkeypatch.setattr(loop, 'get_user_equity', slow)


async def test_two_loops_one_delivery_enter_once(db, venue, creds, notes, fast_sleep, monkeypatch):
    user, signal = make_user(db, creds), make_signal(db)
    loops = [htl.HostedTradingLoop(FakePool(db, yields=True)) for _ in range(2)]
    for loop in loops:
        slow_equity(monkeypatch, loop)
    results = await asyncio.gather(*[loop.execute_trade(user, dict(signal)) for loop in loops])
    assert len(iocs(venue)) == 1 and sorted(results) == [False, True]
    assert len(active(db)) == 1


async def test_ack_is_conditional(db, venue, creds, notes, fast_sleep):
    user, signal = make_user(db, creds), make_signal(db)
    db.deliveries[signal['delivery_id']].update(acknowledged=True, acknowledged_at=db.now())
    loop = htl.HostedTradingLoop(FakePool(db))
    before = len(venue.calls)
    assert await loop.execute_trade(user, signal) is False
    assert venue.calls[before:] == [] and db.positions == {}


@pytest.mark.parametrize('n_loops', [1, 2])
async def test_two_deliveries_one_user_enter_once(n_loops, db, venue, creds, notes, fast_sleep, monkeypatch):
    user = make_user(db, creds)
    signals = [make_signal(db), make_signal(db)]
    loops = [htl.HostedTradingLoop(FakePool(db, yields=True)) for _ in range(n_loops)]
    for loop in loops:
        slow_equity(monkeypatch, loop)
    seen = []
    db.hook = lambda *a: seen.append(len(active(db)))
    await asyncio.gather(*[loops[i % n_loops].execute_trade(user, s) for i, s in enumerate(signals)])
    assert len(iocs(venue)) == 1 and len(active(db)) == 1 and max(seen) == 1


# ================================================================ the other container's lane during a live entry
def during_entry(monkeypatch, after_ioc=None, after_sl=None, before_tp=None, after_tp=None):
    """Await a callback at the entry's awaits around the SL and TP placements."""
    real_sl, real_tp = htl.place_sl_order_with_retry, htl.place_tp_order_with_retry

    async def sl(**kw):
        if after_ioc:
            await after_ioc()
        result = await real_sl(**kw)
        if after_sl:
            await after_sl()
        return result

    async def tp(**kw):
        if before_tp:
            await before_tp()
        result = await real_tp(**kw)
        if after_tp:
            await after_tp()
        return result

    monkeypatch.setattr(htl, 'place_sl_order_with_retry', sl)
    monkeypatch.setattr(htl, 'place_tp_order_with_retry', tp)


@pytest.fixture
def foreign(monkeypatch):
    """The other container has no in-flight token for our user."""
    monkeypatch.setattr(follower_guard, 'is_inflight', lambda *a, **k: False)


@pytest.mark.parametrize('stamp_is_older', [True, False])
async def test_foreign_lane_yields_during_a_live_entry(stamp_is_older, db, venue, creds, notes, fast_sleep,
                                                       monkeypatch, foreign):
    """Only opened_at being older than the acknowledgment keeps the other lane off: the counter-case proves it."""
    user, signal = make_user(db, creds), make_signal(db)
    g, world = guardian(db, venue)
    acted = []

    async def look():
        if not stamp_is_older:
            for r in active(db):
                r['opened_at'] = db.deliveries[signal['delivery_id']]['acknowledged_at']
        before = len(exchange_calls(venue))
        world.advance(40)
        await tick(g, 'shadow')
        acted.extend(exchange_calls(venue)[before:])

    during_entry(monkeypatch, after_ioc=look, after_sl=look, after_tp=look)
    loop = htl.HostedTradingLoop(FakePool(db))
    result = await loop.execute_trade(user, signal)
    g._pool.shutdown(wait=False)
    if stamp_is_older:
        assert acted == [] and result is True and [r['status'] for r in rows(db)] == ['open']
    else:
        assert acted, 'the lane never acted: this test would pass without the older stamp'


async def test_foreign_lane_restores_then_promotion_succeeds(db, venue, creds, notes, fast_sleep, monkeypatch,
                                                             foreign):
    user, signal = make_user(db, creds), make_signal(db)
    g, world = guardian(db, venue)
    restored = []

    async def look():
        world.advance(200)
        await tick(g, 'shadow')
        restored.extend(dict(r) for r in rows(db))

    during_entry(monkeypatch, after_tp=look)
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop.execute_trade(user, signal) is True
    g._pool.shutdown(wait=False)
    assert [r['status'] for r in restored] == ['open']
    [row] = rows(db)
    [sl, tp] = venue.orders(WALLET)
    assert (row['status'], row['sl_order_id'], row['tp_order_id']) == ('open', str(sl['oid']), str(tp['oid']))
    assert row['entry_order_id'] not in ('pending-entry', 'not-entered') and row['quantity'] == 4000.0
    assert not end_state_problems(db, venue, 'BUY')


async def test_foreign_lane_keeps_a_stalled_entry_that_has_its_stop(venue, creds, notes, fast_sleep, monkeypatch, foreign):
    db = MonitorDB()
    user, signal = make_user(db, creds), make_signal(db)
    g, world = guardian(db, venue)
    seen = []

    async def look():
        world.advance(200)
        await tick(g, 'shadow')
        seen.append((venue.szi(WALLET, 'ADA'), [r['status'] for r in rows(db)]))

    during_entry(monkeypatch, before_tp=look)
    loop = htl.HostedTradingLoop(FakePool(db))
    most = []
    db.hook = lambda *a: most.append(len(active(db)))
    # P1: the SL rests and only the TP is still missing, so the lane restores instead of closing; the entry finishes
    assert await loop.execute_trade(user, signal) is True
    g._pool.shutdown(wait=False)
    assert seen == [(4000.0, ['open'])]
    assert end_state_problems(db, venue, 'BUY') == [] and max(most) == 1 and db.trades == []


# ================================================================ the order of steps on the normal path
async def test_no_db_statement_between_ioc_and_tp(db, venue, creds, notes, fast_sleep):
    user, signal = make_user(db, creds), make_signal(db)
    loop = htl.HostedTradingLoop(FakePool(db))
    tape = []
    with tapped(db, venue, lambda when, kind, label: tape.append((when, kind, label))):
        assert await loop.execute_trade(user, signal) is True
    steps = [(kind, label) for when, kind, label in tape if when == 'before']
    at = lambda kind, needle, start=0: next(i for i in range(start, len(steps))
                                            if steps[i][0] == kind and needle in steps[i][1])
    pre = at('db', 'hle:pre_row')
    reread = at('venue', 'user_state', pre)
    mids = at('venue', 'all_mids', pre)
    ioc = at('venue', 'order:ioc')
    tp = at('venue', 'order:tp')
    assert pre < reread < mids < ioc < tp
    assert [s for s in steps[ioc:tp + 1] if s[0] != 'venue'] == []


# ================================================================ pre-row refusals
@pytest.mark.parametrize('needle', ['hle:lock', 'hle:blocker', 'hle:ack_touch', 'hle:pre_row'])
async def test_pre_row_failure_sends_no_entry(needle, db, venue, creds, notes, fast_sleep):
    user, signal = make_user(db, creds), make_signal(db)
    db.fail_next.append((needle, RuntimeError('db down')))
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop.execute_trade(user, signal) is False
    assert venue.order_calls() == [] and db.positions == {}
    assert len([1 for _, s, _ in db.log if needle in s]) == 1                  # one attempt, never retried
    assert db.errors('ENTRY_PRE_ROW_FAILED')
    assert any(t == 'ENTRY_PRE_ROW_FAILED (HL)' and lvl == 'error' for t, lvl, _ in notes)


@pytest.mark.parametrize('blocker', ['needs_recovery_other_coin', 'open_same_coin', 'open_other_coin'])
async def test_active_row_blocks_entry(blocker, db, venue, creds, notes, fast_sleep):
    """A1: an older active row means 'not yet': no order, the delivery released, one alarm over many polls."""
    user, signal = make_user(db, creds), make_signal(db)
    status, coin = {'needs_recovery_other_coin': ('needs_recovery', 'BTC'), 'open_same_coin': ('open', 'ADA'),
                    'open_other_coin': ('open', 'BTC')}[blocker]
    db.add_position(user_id=7, status=status, hl_coin=coin, symbol=coin + '/USDT')
    loop = htl.HostedTradingLoop(FakePool(db))
    results = [await loop.execute_trade(user, signal) for _ in range(2 if blocker != 'open_other_coin' else 1)]
    d = db.deliveries[signal['delivery_id']]
    if blocker == 'open_other_coin':
        assert results == [True] and len(iocs(venue)) == 1
        return
    assert results == [False, False] and venue.order_calls() == []
    assert (d['acknowledged'], d['acknowledged_at']) == (False, None) and len(rows(db)) == 1
    assert len(db.errors('ENTRY_WAITING_FOR_ROW')) == 1
    assert [t for t, _, _ in notes if 'ENTRY_WAITING' in t] == ['ENTRY_WAITING_FOR_ROW (HL)']


async def test_a_row_of_the_same_signal_appearing_after_dedup_is_terminal(db, venue, creds, notes, fast_sleep):
    user, signal = make_user(db, creds), make_signal(db)

    def appear(account, *a):
        db.add_position(user_id=7, status='open', signal_id=1)
        return NotImplemented
    venue.script('update_leverage', appear)
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop.execute_trade(user, signal) is False
    assert venue.order_calls() == [] and db.deliveries[signal['delivery_id']]['acknowledged'] is True
    assert db.errors('ENTRY_BLOCKED_ACTIVE_ROW') and not db.errors('ENTRY_WAITING_FOR_ROW')


@pytest.mark.parametrize('how', ['position', 'read_error', 'bad_shape'])
async def test_position_appearing_after_dedup_blocks_entry(how, db, venue, creds, notes, fast_sleep):
    """update_leverage is the last venue call after dedup and before the pre-row."""
    user, signal = make_user(db, creds), make_signal(db)

    def change(account, *a):
        if how == 'position':
            venue.set_position(WALLET, 'ADA', 10.0, 0.5)
        else:
            venue.script('user_state', lambda *x: TimeoutError('read') if how == 'read_error' else {}, times=1)
        return NotImplemented
    venue.script('update_leverage', change)
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop.execute_trade(user, signal) is False
    assert venue.order_calls() == []
    [row] = rows(db)
    assert (row['status'], row['entry_order_id']) == ('closed_manual', 'not-entered')


async def test_entry_start_too_late(db, venue, creds, notes, fast_sleep, monkeypatch):
    user, signal = make_user(db, creds), make_signal(db)
    times = iter([0.0])
    monkeypatch.setattr(htl, '_mono', lambda: next(times, 121.0), raising=False)
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop.execute_trade(user, signal) is False
    assert venue.order_calls() == []
    [row] = rows(db)
    assert (row['status'], row['entry_order_id']) == ('closed_manual', 'not-entered')
    assert db.errors('ENTRY_START_TOO_LATE') and any(t == 'ENTRY_START_TOO_LATE (HL)' for t, _, _ in notes)


async def test_rejected_entry_ends_row_and_allows_retry(db, venue, creds, notes, fast_sleep):
    user, signal = make_user(db, creds), make_signal(db)
    venue.script('order', lambda a, c, b, sz, px, ot, ro: fake_hl.err_status('rejected') if is_ioc(ot, ro)
                 else NotImplemented, times=3)
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop.execute_trade(user, signal) is False
    [row] = rows(db)
    assert (row['status'], row['entry_order_id']) == ('closed_manual', 'not-entered')
    db.deliveries[signal['delivery_id']].update(acknowledged=False, acknowledged_at=None)
    assert await loop.execute_trade(user, signal) is True and len(iocs(venue)) == 4


async def test_a_lane_ended_pre_row_blocks_a_retry(db, venue, creds, notes, fast_sleep):
    """A row the lane ended keeps 'pending-entry': it may have traded."""
    user, signal = make_user(db, creds), make_signal(db)
    db.add_position(user_id=7, signal_id=1, status='closed_manual', entry_order_id='pending-entry')
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop.execute_trade(user, signal) is False
    assert venue.order_calls() == [] and len(rows(db)) == 1


# ================================================================ the one row's content and its failure updates
FULL = {'user_id': 7, 'signal_id': 1, 'entry_order_id': '1001', 'tp_order_id': '1004', 'sl_order_id': '1003',
        'symbol': 'ADA/USDT', 'hl_coin': 'ADA', 'side': 'BUY', 'quantity': 4000.0, 'leverage': 5.0,
        'entry_fill_price': 0.5025, 'target_tp': 0.55, 'target_sl': 0.45, 'status': 'open', 'first_fill_at': None,
        'last_fill_at': None, 'entry_cloids': True}


@pytest.mark.parametrize('case', ['full', 'partial', 'tp_failed_enforce'])
async def test_open_row_equals_todays_insert(case, db, venue, creds, notes, fast_sleep, monkeypatch):
    """Every column of the finished row, as 605d753's INSERT wrote it."""
    user, signal = make_user(db, creds), make_signal(db)
    want = dict(FULL)
    if case == 'partial':
        partial_fill(venue)
        want['quantity'] = 2000.0
    if case == 'tp_failed_enforce':
        monkeypatch.setenv('GUARDIAN_MODE', 'enforce')
        venue.script('order', reject('tp'))
        want['tp_order_id'] = None
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop.execute_trade(user, signal) is True
    [row] = rows(db)
    assert isinstance(row['opened_at'], datetime)
    assert {k: v for k, v in row.items() if k not in ('id', 'opened_at')} == want


def fail_statements(db, *prefixes):
    """Raise on the statements starting with any of `prefixes` (605d753's untagged INSERT included)."""
    def hook(when, kind, sql):
        if when == 'before' and sql.startswith(prefixes):
            raise RuntimeError('db down')
    db.hook = hook


PROMOTION = ('/* hle:promote', 'INSERT INTO open_positions')
RECOVERY = ('/* hle:recover', 'INSERT INTO open_positions')


@pytest.mark.parametrize('mode', MODES)
async def test_promotion_failure_is_restored_by_the_lane(mode, db, venue, creds, notes, fast_sleep, monkeypatch):
    monkeypatch.setenv('GUARDIAN_MODE', mode)
    user, signal = make_user(db, creds), make_signal(db)
    world = clock(db, venue)
    fail_statements(db, *PROMOTION)
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop.execute_trade(user, signal) is True
    db.hook = None
    assert len(venue.orders(WALLET)) == 2
    assert [r['status'] for r in rows(db)] == ['needs_recovery']
    await recover(db, venue, mode, world.t)
    assert end_state_problems(db, venue, 'BUY') == [] and [r['status'] for r in rows(db)] == ['open']
    assert venue.szi(WALLET, 'ADA') == 4000.0


@pytest.mark.parametrize('mode', MODES)
async def test_recover_update_failure_keeps_one_row(mode, db, venue, creds, notes, fast_sleep, monkeypatch):
    monkeypatch.setenv('GUARDIAN_MODE', mode)
    user, signal = make_user(db, creds), make_signal(db)
    g, world = guardian(db, venue)
    venue.script('order', reject('sl'))
    venue.script('order', close_fails)
    fail_statements(db, *RECOVERY)
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop.execute_trade(user, signal) is False
    db.hook = None
    venue._scripts.clear()
    assert [r['status'] for r in rows(db)] == ['needs_recovery']
    before = len(exchange_calls(venue))
    world.advance(60)
    await tick(g, mode)
    assert exchange_calls(venue)[before:] == []                                 # inside the 180 s window
    world.advance(140)
    await tick(g, mode)
    g._pool.shutdown(wait=False)
    assert exchange_calls(venue)[before:], 'the lane did not act past 180 s'
    assert len(rows(db)) == 1


async def test_live_failure_is_acted_on_next_tick(venue, creds, notes, fast_sleep):
    db = MonitorDB()
    user, signal = make_user(db, creds), make_signal(db)
    g, world = guardian(db, venue)
    venue.script('order', reject('sl'))
    venue.script('order', close_fails)
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop.execute_trade(user, signal) is False
    venue._scripts.clear()
    world.advance(30)
    await tick(g, 'shadow')
    g._pool.shutdown(wait=False)
    assert venue.szi(WALLET, 'ADA') == 0.0 and [r['status'] for r in rows(db)] == ['open']
    await run_monitor(db)
    await run_monitor(db)
    assert [r['status'] for r in rows(db)] == ['closed'] and len(db.trades) == 1       # M6: billed once


@pytest.mark.parametrize('mode', MODES)
async def test_sl_accepted_but_raised_is_kept(mode, db, venue, creds, notes, fast_sleep, monkeypatch):
    monkeypatch.setenv('GUARDIAN_MODE', mode)
    user, signal = make_user(db, creds), make_signal(db)
    world = clock(db, venue)

    def rests_then_raises(*args):
        if 'trigger' not in args[5] or args[5]['trigger']['tpsl'] != 'sl':
            return NotImplemented
        venue._default_order(*args)
        return TimeoutError('read timed out')
    venue.script('order', rests_then_raises)
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop.execute_trade(user, signal) is True
    assert end_state_problems(db, venue, 'BUY') == []
    await recover(db, venue, mode, world.t)
    assert end_state_problems(db, venue, 'BUY') == []


# ================================================================ entry proof and leg adoption
@pytest.mark.parametrize('mode', MODES)
async def test_hand_opened_position_is_never_touched(mode, db, venue, creds, notes, fast_sleep):
    user, signal = make_user(db, creds), make_signal(db)
    g, world = guardian(db, venue)
    loop = htl.HostedTradingLoop(FakePool(db))

    def die_before_the_ioc(when, kind, label):
        if (when, label) == ('before', 'all_mids'):
            raise Kill()
    with tapped(db, venue, die_before_the_ioc), pytest.raises(Kill):
        await loop.execute_trade(user, signal)
    follower_guard._inflight.clear()
    world.advance(200)
    venue.set_position(WALLET, 'ADA', 2000.0, 0.5)
    venue.add_fill(WALLET, 'ADA', 'B', 2000.0, 0.5, 'Open Long', venue.now_ms, 999)
    before = len(exchange_calls(venue))
    for _ in range(3):
        await tick(g, mode)
        world.advance(130)
    g._pool.shutdown(wait=False)
    assert exchange_calls(venue)[before:] == []
    assert venue.szi(WALLET, 'ADA') == 2000.0
    assert [(r['status'], r['entry_order_id']) for r in rows(db)] == [('closed_manual', 'not-entered')]


PROOF_CASES = {
    # (seconds after opened_at, side, size, dir, oid) fills; live size -> proven
    'no_fills': ([], 2000.0, False),
    'two_opening_orders': ([(1, 'B', 1000, 'Open Long', 1), (2, 'B', 1000, 'Open Long', 2)], 2000.0, False),
    'one_order_partial_fills': ([(1, 'B', 500, 'Open Long', 1), (2, 'B', 700, 'Open Long', 1),
                                 (3, 'B', 800, 'Open Long', 1)], 2000.0, True),
    'all_exited_then_other_position': ([(1, 'B', 10, 'Open Long', 1), (5, 'A', 10, 'Close Long', 2)], 8.0, False),
    'partial_take_profit': ([(1, 'B', 10, 'Open Long', 1), (5, 'A', 4, 'Close Long', 2)], 6.0, True),
    'order_started_too_late': ([(181, 'B', 2000, 'Open Long', 1)], 2000.0, False),
    'smaller_than_live': ([(1, 'B', 1000, 'Open Long', 1)], 2000.0, False),
    'exit_before_our_entry': ([(-10, 'A', 2000, 'Close Long', 2), (1, 'B', 2000, 'Open Long', 1)], 2000.0, True),
    'first_fill_before_opened_at': ([(-5, 'B', 2000, 'Open Long', 1)], 2000.0, True),
}


@pytest.mark.parametrize('case', ['read_error'] + sorted(PROOF_CASES))
async def test_entry_proof_rules(case, db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    row = nr_row(db)
    fills, live, proven = PROOF_CASES.get(case, ([(1, 'B', 2000, 'Open Long', 1)], 2000.0, False))
    venue.set_position(WALLET, 'ADA', live, 0.5)
    for after, side, sz, dir_, oid in fills:
        venue.add_fill(WALLET, 'ADA', side, sz, 0.5, dir_, venue.now_ms + after * 1000, oid)
    await g._refresh_marks(lane=True)
    if case == 'read_error':
        venue.script('user_fills_by_time', lambda *a: TimeoutError('read'))
    pos = g._pos(venue._default_user_state(WALLET), 'ADA')
    user = {'user_id': 7, 'api_key': db.users[7]['api_key'], 'email': db.users[7]['email']}
    assert await g._prove_entry(user, WALLET, 'ADA', dict(row), pos) is proven
    g._pool.shutdown(wait=False)
    assert db.positions[row['id']]['entry_order_id'] == ('1' if proven else 'pending-entry')
    assert bool(db.errors('GUARDIAN_ROW_ENTRY_UNPROVEN')) is (not proven and case != 'read_error')


LEG_CASES = {
    # add_order(side, size, trigger, type, reduce_only, position_tpsl) -> adopted as
    'our_sl': (('A', 4000, 0.45, 'Stop Market', True, False), 'sl_order_id'),
    'our_tp': (('A', 4000, 0.55, 'Take Profit Limit', True, False), 'tp_order_id'),
    'half_size_sl': (('A', 2000, 0.45, 'Stop Market', True, False), 'sl_order_id'),      # A5: still ours
    'wrong_level': (('A', 4000, 0.44, 'Stop Market', True, False), None),
    'wrong_side': (('B', 4000, 0.45, 'Stop Market', True, False), None),
    'wrong_kind': (('A', 4000, 0.45, 'Stop Limit', True, False), None),
    'not_reduce_only': (('A', 4000, 0.45, 'Stop Market', False, False), None),
    'position_tpsl': (('A', 4000, 0.45, 'Stop Market', True, True), None),
    'larger_than_the_row': (('A', 4001, 0.45, 'Stop Market', True, False), None),
}


@pytest.mark.parametrize('case', sorted(LEG_CASES) + ['duplicates'])
async def test_leg_adoption_rules(case, db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, _ = guardian(db, venue)
    row = nr_row(db)
    order, key = LEG_CASES.get(case, (LEG_CASES['our_sl'][0], 'sl_order_id'))
    oids = [venue.add_order(WALLET, 'ADA', order[0], order[1], order[2], order[3], order[4], order[5])
            for _ in range(2 if case == 'duplicates' else 1)]
    await g._refresh_marks(lane=True)
    legs = g._legs(venue.orders(WALLET), 'ADA')
    rec = follower_guard.rec_from_row(row, 'mark', bg.TP_TRIGGER_LIMIT)
    user = {'user_id': 7, 'api_key': db.users[7]['api_key'], 'email': db.users[7]['email']}
    live = dict(row, _ours={str(o) for o in oids})          # proven ours by cloid: only the shape is judged here
    assert await g._adopt_row_legs(user, 'ADA', live, rec, None, legs) is (key is not None)
    g._pool.shutdown(wait=False)
    stored = db.positions[row['id']]
    assert stored['sl_order_id'] == (str(oids[0]) if key == 'sl_order_id' else None)
    assert stored['tp_order_id'] == (str(oids[0]) if key == 'tp_order_id' else None)
    assert {str(o) for o in live.get('_extra_oids', ())} == {str(o) for o in oids[1:]}


async def test_rowless_position_legs_are_never_adopted_or_touched(db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    venue.add_order(WALLET, 'ADA', 'A', 4000, 0.45, 'Stop Market')
    world.advance(200)
    await tick(g, 'enforce', full=True)
    g._pool.shutdown(wait=False)
    assert exchange_calls(venue) == [] and db.positions == {}


async def test_legacy_needs_recovery_row_unchanged(db, venue, creds, notes, fast_sleep, monkeypatch):
    async def no_proof(*a, **k):
        raise AssertionError('a legacy row must not be entry-proved')
    monkeypatch.setattr(pg.HLPositionGuardian, '_prove_entry', no_proof, raising=False)
    make_user(db, creds)
    g, world = guardian(db, venue)
    nr_row(db, entry_order_id='555')
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    world.advance(200)
    await tick(g, 'shadow')
    g._pool.shutdown(wait=False)
    assert venue.szi(WALLET, 'ADA') == 0.0 and [r['status'] for r in rows(db)] == ['closed']
    assert not db.errors('GUARDIAN_EXCEPTION')


# ================================================================ with CLOSE jobs
def most_active(db):
    seen = [0]

    def hook(*a):
        for uid in db.users:
            seen[0] = max(seen[0], len(active(db, uid)))
    db.hook = hook
    return seen


async def test_close_during_entry_is_deferred_then_runs(venue, creds, notes, fast_sleep, clog, monkeypatch):
    db = CloseDB()
    user, signal = make_user(db, creds), make_signal(db)
    loop, other = htl.HostedTradingLoop(FakePool(db)), htl.HostedTradingLoop(FakePool(db))
    seen = []

    async def close_arrives():
        """broadcast-close matches the signal's active rows, then the other container runs the job."""
        for r in active(db):
            db.add_master_close('a' * 32)
            db.add_job(r['id'], 7, 'a' * 32)
        before = len(exchange_calls(venue))
        with monkeypatch.context() as m:
            m.setattr(follower_guard, 'is_inflight', lambda *a, **k: False)
            await other.process_close_jobs()
        seen.append(([j['status'] for j in db.close_jobs.values()], exchange_calls(venue)[before:]))

    during_entry(monkeypatch, after_ioc=close_arrives)
    assert await loop.execute_trade(user, signal) is True
    assert seen == [(['deferred'], [])]
    await loop.process_close_jobs()
    assert venue.szi(WALLET, 'ADA') == 0.0 and venue.orders(WALLET) == []
    assert [j['status'] for j in db.close_jobs.values()] == ['done']


async def test_close_then_new_entry_in_one_cycle_is_not_lost(venue, creds, notes, fast_sleep, clog, monkeypatch):
    db = CloseDB()
    monkeypatch.setattr(pm, 'cipher', Fernet(os.environ['CREDENTIALS_ENCRYPTION_KEY'].encode()))
    monitor = pm.PositionMonitor(FakePool(db))

    async def no_scan(user):
        return []
    monkeypatch.setattr(monitor, 'scan_exchange_fills', no_scan)
    db.add_signal('old')
    old, _, _, _ = arm(db, venue, creds)
    make_signal(db)
    loop = htl.HostedTradingLoop(FakePool(db))
    seen = most_active(db)
    await loop.poll_and_execute()                       # the close job runs, then the entry finds the row still open
    await loop.poll_and_execute()
    assert db.job(old['id'])['status'] == 'done' and db.positions[old['id']]['status'] == 'open'
    assert iocs(venue) == []
    await monitor.check_position(monitor_row(db, old))
    await loop.poll_and_execute()
    await loop.poll_and_execute()
    assert len(iocs(venue)) == 1 and seen == [1]
    assert [r['status'] for r in rows(db)] == ['closed', 'open']
    assert len(db.errors('ENTRY_WAITING_FOR_ROW')) == 1
    assert len([t for t, _, _ in notes if t == 'ENTRY_WAITING_FOR_ROW (HL)']) == 1


# ================================================================ waiting deliveries
async def test_waiting_delivery_does_not_block_the_recovery_lane(db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    nr_row(db, opened_at=world.t - timedelta(seconds=200))
    make_signal(db)
    loop = htl.HostedTradingLoop(FakePool(db))
    seen = most_active(db)
    for _ in range(40):
        await loop.poll_and_execute()
        await tick(g, 'shadow')
        world.advance(10)
    g._pool.shutdown(wait=False)
    assert [r['status'] for r in rows(db)] == ['closed_manual', 'open']
    assert len(iocs(venue)) == 1 and seen == [1]


async def test_waiting_delivery_expires_after_15_minutes(db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    world = clock(db, venue)
    blocker = nr_row(db)
    signal = make_signal(db)
    loop = htl.HostedTradingLoop(FakePool(db))
    for _ in range(100):
        await loop.poll_and_execute()
        world.advance(10)
    blocker['status'] = 'closed_manual'
    await loop.poll_and_execute()
    assert venue.order_calls() == [] and len(rows(db)) == 1
    assert db.deliveries[signal['delivery_id']]['acknowledged'] is False
    assert len(db.errors('ENTRY_WAITING_FOR_ROW')) == 1


# ================================================================ the entry lock
async def test_batch_keeps_serial_order(db, venue, creds, notes, fast_sleep, monkeypatch):
    """25 users in one gather; every venue call costs 10 s of htl._mono."""
    uids = range(101, 126)
    for uid in uids:
        make_user(db, creds, uid)
    s = db.add_signal('batch')
    for uid in uids:
        db.add_delivery(uid, s['id'])
    now = [0.0]
    monkeypatch.setattr(htl, '_mono', lambda: now[0], raising=False)
    monkeypatch.setattr(htl, 'ENTRY_WEIGHT_CEILING', 10 ** 9)   # 25 at once: pacing (parity 1.6) is tested apart
    loop = htl.HostedTradingLoop(FakePool(db, yields=True))
    start = len(venue.calls)

    def cost(when, kind, label):
        if (when, kind) == ('after', 'venue'):
            now[0] += 10.0
    with tapped(db, venue, cost):
        await loop.poll_and_execute()
    calls = [(n, a[0] if a else None, venue_label(n, a)) for t, n, a in venue.calls[start:] if t != 'ctor']
    for uid in uids:
        w = wallet_of(uid)
        mine = [i for i, (n, addr, _) in enumerate(calls) if addr == w]
        first = mine[0]
        tp = next(i for i in mine if calls[i][2] == 'order:tp')
        assert len([i for i in mine if calls[i][2] == 'order:ioc']) == 1 and tp > first
    # one user at a time under the lock: from its open-orders dedup read to its update_leverage no other user's
    under_lock = [(addr, n) for n, addr, _ in calls if n in ('open_orders', 'update_leverage')]
    assert [n for _, n in under_lock] == ['open_orders', 'update_leverage'] * 25
    assert all(a[0] == b[0] for a, b in zip(under_lock[::2], under_lock[1::2]))
    assert len(active(db)) == 25 and not db.errors('ENTRY_START_TOO_LATE')


async def test_entry_lock_released_on_every_exit(db, venue, creds, notes, fast_sleep, monkeypatch):
    """Every early return and raise, then a second user enters. The lock is also free for the failure exits' log
    and mail awaits."""
    assert htl.DB_STEP_TIMEOUT_S == 20.0
    monkeypatch.setattr(htl, 'ENTRY_WEIGHT_CEILING', 10 ** 9)   # 30+ entries at once: pacing is tested apart
    loop = htl.HostedTradingLoop(FakePool(db))
    held = []
    db.hook = lambda when, kind, sql: held.append(loop._entry_lock.locked()) if (
        'INSERT INTO error_logs' in sql and when == 'before') else None
    watched = db.hook

    def state_fails_after_leverage(shape):
        def change(*a):
            venue.script('user_state', lambda *x: shape, times=1)
            return NotImplemented
        venue.script('update_leverage', change)

    def die_at_ioc():
        ioc_script(venue, lambda *a: Kill())

    async def hung_pre_row(uid):
        lock = db.entry_locks.setdefault(uid, asyncio.Lock())
        await lock.acquire()                     # another session never lets go of the advisory lock

    too_late = iter([0.0])
    cases = {
        'ack_taken': dict(signal=dict(acked=True)),
        'ack_raises': dict(fail='hle:ack', raises=RuntimeError),
        'no_credentials': dict(user=dict(hl_private_key_encrypted=None)),
        'dedup': dict(setup=lambda uid: venue.set_position(wallet_of(uid), 'ADA', 5.0, 0.5)),
        'no_equity': dict(setup=lambda uid: venue.acct(wallet_of(uid)).update(equity=0.0)),
        'missing_sl': dict(signal=dict(stop_loss=None)),
        'negative_sl': dict(signal=dict(stop_loss=-1.0)),
        'zero_distance': dict(signal=dict(stop_loss=0.5)),
        'size_zero': dict(setup=lambda uid: venue.acct(wallet_of(uid)).update(equity=1e-9)),
        'pre_row_raises': dict(fail='hle:pre_row'),
        'blocked': dict(setup=lambda uid: db.add_position(user_id=uid, status='needs_recovery')),
        'reread': dict(setup=lambda uid: state_fails_after_leverage({})),
        'too_late': dict(mono=lambda: next(too_late, 121.0)),
        'rejected': dict(setup=lambda uid: ioc_script(venue, lambda *a: fake_hl.err_status('rejected'))),
        'ioc_kill': dict(setup=lambda uid: die_at_ioc(), raises=Kill),
        'success': dict(),
        'hung_pre_row': dict(hang=True),
    }
    for n, (name, case) in enumerate(cases.items()):
        uid, second = 200 + 2 * n, 201 + 2 * n
        venue._scripts.clear()
        user = dict(make_user(db, creds, uid), **case.get('user', {}))
        signal = make_signal(db, uid=uid)
        for k, v in case.get('signal', {}).items():
            if k == 'acked':
                db.deliveries[signal['delivery_id']].update(acknowledged=True, acknowledged_at=db.now())
            else:
                signal[k] = v
        if 'setup' in case:
            case['setup'](uid)
        if 'fail' in case:
            db.fail_next.append((case['fail'], RuntimeError('db down')))
        with monkeypatch.context() as m:
            m.setattr(htl, '_mono', case.get('mono', htl._mono))
            if case.get('hang'):
                await hung_pre_row(uid)
                m.setattr(htl, 'DB_STEP_TIMEOUT_S', 0.05)
            held.clear()
            try:
                await asyncio.wait_for(loop.execute_trade(user, signal), 5)
                assert 'raises' not in case, name
            except BaseException as e:
                assert isinstance(e, case.get('raises', ())), (name, e)
        assert not loop._entry_lock.locked(), name
        if name in ('pre_row_raises', 'blocked', 'reread', 'too_late', 'hung_pre_row'):
            assert held and not any(held), (name, held)
        if case.get('hang'):
            db.entry_locks[uid].release()
        venue._scripts.clear()
        db.fail_next.clear()
        db.hook = watched
        nxt = make_user(db, creds, second)
        assert await asyncio.wait_for(loop.execute_trade(nxt, make_signal(db, uid=second)), 5) is True, name


# ---- ADDENDUM 2 ------------------------------------------------ B2: duplicate legs on the shadow / off path
def duplicate_bracket(db, venue, sl_sizes=(4000.0, 4000.0)):
    row = nr_row(db, entry_order_id='555')
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    sls = [venue.add_order(WALLET, 'ADA', 'A', size, 0.45, 'Stop Market') for size in sl_sizes]
    tp = venue.add_order(WALLET, 'ADA', 'A', 4000.0, 0.55, 'Take Profit Limit')
    our_legs(venue, row)
    return sls, tp


def resting(venue):
    return [o['oid'] for o in venue.orders(WALLET)]


@pytest.mark.parametrize('mode', ['off', 'shadow'])
async def test_duplicate_legs_are_cancelled_before_the_restore(mode, db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    sls, tp = duplicate_bracket(db, venue)
    world.advance(200)
    await tick(g, mode)
    g._pool.shutdown(wait=False)
    [row] = rows(db)
    assert (row['status'], row['sl_order_id'], row['tp_order_id']) == ('open', str(sls[0]), str(tp))
    assert resting(venue) == [sls[0], tp]


async def test_a_failed_duplicate_cancel_keeps_the_row_and_retries(db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    sls, tp = duplicate_bracket(db, venue)
    venue.script('cancel', lambda *a: TimeoutError('read timed out'))
    world.advance(200)
    await tick(g, 'shadow')
    assert [r['status'] for r in rows(db)] == ['needs_recovery'] and resting(venue) == [sls[0], sls[1], tp]
    [error] = db.errors('GUARDIAN_ROW_DUPLICATE_CANCEL_FAILED')
    assert error['context']['severity'] == 'critical' and str(sls[1]) in error['context']['oids']
    venue._scripts.clear()
    world.advance(30)
    await tick(g, 'shadow')
    g._pool.shutdown(wait=False)
    assert [r['status'] for r in rows(db)] == ['open'] and resting(venue) == [sls[0], tp]


async def test_duplicates_with_an_expired_wallet_are_named_and_the_row_restored(db, venue, creds, notes,
                                                                               fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    sls, tp = duplicate_bracket(db, venue)
    world.advance(200)
    db.users[7]['api_wallet_expires_at'] = world.t - timedelta(days=1)
    await tick(g, 'shadow')
    g._pool.shutdown(wait=False)
    assert [r['status'] for r in rows(db)] == ['open'] and resting(venue) == [sls[0], sls[1], tp]
    [error] = db.errors('GUARDIAN_ROW_DUPLICATE_LEGS_KEPT')
    assert error['context']['severity'] == 'critical' and str(sls[1]) in error['context']['oids']


async def test_a_covering_duplicate_beside_a_short_recorded_sl_is_never_cancelled(db, venue, creds, notes,
                                                                                 fast_sleep):
    """A5 over B2, C4: the first match (recorded) is half size, the 'duplicate' is the only covering SL: the row
    takes it and the short one is cancelled."""
    make_user(db, creds)
    g, world = guardian(db, venue)
    sls, tp = duplicate_bracket(db, venue, sl_sizes=(2000.0, 4000.0))
    world.advance(200)
    await tick(g, 'shadow')
    g._pool.shutdown(wait=False)
    assert exchange_calls(venue) == [('cancel', (WALLET, 'ADA', sls[0]))] and resting(venue) == [sls[1], tp]
    [row] = rows(db)
    assert (row['status'], row['sl_order_id'], row['tp_order_id']) == ('open', str(sls[1]), str(tp))
    assert not db.errors('GUARDIAN_ROW_DUPLICATE_LEGS_NEEDED')


# ================================================================ B3: the claim decides atomically
def never_claimed(db, signal):
    """Hook: the delivery is unacknowledged and unstamped around every statement."""
    seen = []
    d = db.deliveries[signal['delivery_id']]
    db.hook = lambda *a: seen.append((d['acknowledged'], d['acknowledged_at']))
    return seen


async def test_claim_refused_for_an_old_signal(db, venue, creds, notes, fast_sleep):
    user, signal = make_user(db, creds), make_signal(db)
    db.signals[1]['created_at'] = db.now() - timedelta(minutes=16)
    seen = never_claimed(db, signal)
    loop = htl.HostedTradingLoop(FakePool(db))
    before = len(venue.calls)
    assert await loop.execute_trade(user, signal) is False
    assert venue.calls[before:] == [] and db.positions == {} and set(seen) == {(False, None)}
    assert db.error_logs == []


async def test_claim_refused_while_a_row_needs_recovery(db, venue, creds, notes, fast_sleep):
    user, signal = make_user(db, creds), make_signal(db)
    nr_row(db, hl_coin='BTC', symbol='BTC/USDT')
    seen = never_claimed(db, signal)
    loop = htl.HostedTradingLoop(FakePool(db))
    before = len(venue.calls)
    for _ in range(3):
        assert await loop.execute_trade(user, signal) is False
    assert venue.calls[before:] == [] and set(seen) == {(False, None)}
    assert len(db.errors('ENTRY_WAITING_FOR_ROW')) == 1
    assert [t for t, _, _ in notes if 'ENTRY_WAITING' in t] == ['ENTRY_WAITING_FOR_ROW (HL)']


# ================================================================ B4: the master already closed this trade
@pytest.mark.parametrize('case', ['closed', 'another_trade_closed', 'no_master_id'])
async def test_a_trade_the_master_already_closed_is_not_entered(case, venue, creds, notes, fast_sleep):
    db = CloseDB()
    user, signal = make_user(db, creds), make_signal(db)
    db.signals[1]['master_trade_id'] = None if case == 'no_master_id' else 'a' * 32
    db.add_master_close(('a' if case == 'closed' else 'b') * 32)
    loop = htl.HostedTradingLoop(FakePool(db))
    result = await loop.execute_trade(user, signal)
    if case != 'closed':
        assert result is True and len(iocs(venue)) == 1
        return
    assert result is False and venue.order_calls() == [] and db.positions == {}
    assert db.deliveries[signal['delivery_id']]['acknowledged'] is True
    assert db.errors('ENTRY_MASTER_ALREADY_CLOSED') and not loop._entry_lock.locked()


# ================================================================ B5: never past the stop or the target
@pytest.mark.parametrize('side,price', [('BUY', 0.45), ('BUY', 0.44), ('BUY', 0.55), ('BUY', 0.56),
                                        ('SELL', 0.55), ('SELL', 0.56), ('SELL', 0.45), ('SELL', 0.44)])
async def test_live_price_at_or_past_a_level_is_not_entered(side, price, db, venue, creds, notes, fast_sleep):
    user, signal = make_user(db, creds), make_signal(db, side)
    venue.mids['ADA'] = price
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop.execute_trade(user, signal) is False
    assert venue.order_calls() == [] and not loop._entry_lock.locked()
    [row] = rows(db)
    assert (row['status'], row['entry_order_id']) == ('closed_manual', 'not-entered')
    assert len(db.errors('ENTRY_PRICE_PAST_LEVEL')) == 1
    assert [t for t, _, _ in notes if 'PAST_LEVEL' in t] == ['ENTRY_PRICE_PAST_LEVEL (HL)']


async def test_a_failed_price_fetch_enters_nothing(db, venue, creds, notes, fast_sleep):
    user, signal = make_user(db, creds), make_signal(db)
    venue.mids['ADA'] = 0.44
    venue.script('all_mids', lambda: TimeoutError('read'))
    loop = htl.HostedTradingLoop(FakePool(db))
    await loop.execute_trade(user, signal)
    assert iocs(venue) == [] and len(db.errors('ENTRY_NO_PRICE')) == 1
    assert [(r['status'], r['entry_order_id']) for r in rows(db)] == [('closed_manual', 'not-entered')]


# ================================================================ B6: newest signal first
async def test_the_newest_signal_is_entered_first(db, venue, creds, notes, fast_sleep, monkeypatch):
    make_user(db, creds)
    old, new = make_signal(db), make_signal(db)
    db.signals[1]['created_at'] = db.now() - timedelta(minutes=10)
    monkeypatch.setattr(htl.random, 'shuffle', lambda l: l.sort(key=lambda p: p['signal_created_at']))  # worst order
    loop = htl.HostedTradingLoop(FakePool(db))
    await loop.poll_and_execute()
    assert [r['signal_id'] for r in rows(db)] == [2] and len(iocs(venue)) == 1
    assert db.deliveries[old['delivery_id']]['acknowledged'] is False


# ================================================================ B7: the lock's scope
async def test_the_lock_is_free_at_the_ioc_its_retries_and_the_first_sl(db, venue, creds, notes, fast_sleep):
    user, signal = make_user(db, creds), make_signal(db)
    loop = htl.HostedTradingLoop(FakePool(db))
    held = []

    def look(account, coin, is_buy, sz, px, order_type, reduce_only):
        held.append(('ioc' if 'limit' in order_type else order_type['trigger']['tpsl'], loop._entry_lock.locked()))
        return fake_hl.err_status('rejected') if held == [('ioc', False)] else NotImplemented
    venue.script('order', look)
    assert await loop.execute_trade(user, signal) is True
    assert held == [('ioc', False), ('ioc', False), ('sl', False), ('tp', False)]


@pytest.mark.parametrize('case', ['missing', 'negative', 'zero_distance', 'no_credentials', 'exception',
                                  'claim_waiting', 'claim_timeout', 'dedup_timeout', 'past_level', 'open_blocker',
                                  'master_closed'])
async def test_early_exits_release_the_lock_before_they_await(case, db, venue, creds, notes, fast_sleep,
                                                              monkeypatch):
    user, signal = make_user(db, creds), make_signal(db)
    loop = htl.HostedTradingLoop(FakePool(db))
    held = []

    async def spy(*a, **k):
        held.append(loop._entry_lock.locked())
    for name in ('notify_signal_invalid', 'notify_signal_invalid_values', 'notify_admin', 'log_error_to_db'):
        monkeypatch.setattr(htl, name, spy)
    if case == 'missing':
        signal['stop_loss'] = None
    elif case == 'negative':
        signal['stop_loss'] = -1.0
    elif case == 'zero_distance':
        signal['stop_loss'] = signal['entry_price']
    elif case == 'no_credentials':
        user['hl_private_key_encrypted'] = None
    elif case == 'exception':
        signal['entry_price'] = 'x'
    elif case.endswith('_timeout'):
        release = asyncio.Event()
        release.set()
        hang(monkeypatch, loop, case[:-len('_timeout')], release, [])
        monkeypatch.setattr(htl, 'DB_STEP_TIMEOUT_S', 0.05)
    elif case == 'past_level':
        venue.mids['ADA'] = 0.56
    elif case == 'open_blocker':
        db.add_position(user_id=7, status='open')
    elif case == 'master_closed':
        db.signals[1]['master_trade_id'] = 'a' * 32
        db.master_closes = {'a' * 32: {}}
    else:
        nr_row(db)
    assert await loop.execute_trade(user, signal) is False
    assert held and not any(held), held


# ================================================================ B8: real time bounds under the lock
def hang(monkeypatch, loop, step, release, cancelled):
    """The step never returns, and neither does its cleanup (ROLLBACK on a dead connection)."""
    async def forever():
        try:
            await asyncio.Event().wait()
        except BaseException:
            cancelled.append(step)
            await release.wait()
            raise

    if step == 'claim':
        real = fake_pool.FakeConn._run

        async def run(self, verb, sql, args):
            if 'hle:ack */' in sql:
                await forever()
            return await real(self, verb, sql, args)
        monkeypatch.setattr(fake_pool.FakeConn, '_run', run)
    elif step == 'dedup':
        async def dedup(*a, **k):
            await forever()
        monkeypatch.setattr(loop, 'check_any_open_positions_or_orders', dedup)
    else:
        real_tx = fake_pool.FakeConn.transaction

        @contextlib.asynccontextmanager
        async def transaction(self, isolation=None):
            async with real_tx(self, isolation):
                try:
                    yield
                    await forever()                    # the COMMIT never answers
                except BaseException:
                    await release.wait()               # nor does the ROLLBACK
                    raise
        monkeypatch.setattr(fake_pool.FakeConn, 'transaction', transaction)


HUNG = {'claim': 'ENTRY_CLAIM_TIMEOUT', 'dedup': 'ENTRY_DEDUP_TIMEOUT', 'pre_row': 'ENTRY_PRE_ROW_FAILED'}


@pytest.mark.parametrize('step', sorted(HUNG))
async def test_a_step_whose_rollback_hangs_is_abandoned(step, db, venue, creds, notes, fast_sleep, monkeypatch):
    user, signal = make_user(db, creds), make_signal(db)
    loop = htl.HostedTradingLoop(FakePool(db))
    release, cancelled = asyncio.Event(), []
    hang(monkeypatch, loop, step, release, cancelled)
    monkeypatch.setattr(htl, 'DB_STEP_TIMEOUT_S', 0.05, raising=False)
    trade = asyncio.ensure_future(loop.execute_trade(user, signal))
    done, _ = await asyncio.wait({trade}, timeout=5)
    try:
        assert done, 'the bound waited for the hung cleanup'
        assert trade.result() is False and venue.order_calls() == [] and not loop._entry_lock.locked()
        assert db.errors(HUNG[step]) and any(t == HUNG[step] + ' (HL)' for t, _, _ in notes)
        for _ in range(5):
            await asyncio.sleep(0)
        assert cancelled == [step]
    finally:
        release.set()
        trade.cancel()
        await asyncio.sleep(0.05)


@pytest.mark.parametrize('spared, alarm', [('hle:creds', 'ENTRY_DEDUP_TIMEOUT'),
                                           (None, 'ENTRY_CREDENTIALS_UNREADABLE')])
async def test_a_database_that_never_answers_again_still_mails_and_returns(spared, alarm, db, venue, creds, notes,
                                                                          fast_sleep, monkeypatch):
    user, signal = make_user(db, creds), make_signal(db)
    loop = htl.HostedTradingLoop(FakePool(db))
    release, real, claimed = asyncio.Event(), fake_pool.FakeConn._run, []

    async def run(self, verb, sql, args):
        if claimed and not (spared and spared in sql):   # every statement after the claim hangs, cleanup included
            try:
                await asyncio.Event().wait()
            finally:
                await release.wait()
        if 'hle:ack */' in sql:
            claimed.append(1)
        return await real(self, verb, sql, args)
    monkeypatch.setattr(fake_pool.FakeConn, '_run', run)
    monkeypatch.setattr(htl, 'DB_STEP_TIMEOUT_S', 0.05)
    trade = asyncio.ensure_future(loop.execute_trade(user, signal))
    done, _ = await asyncio.wait({trade}, timeout=5)
    try:
        assert done, 'the alarm waited for the hung database'
        assert trade.result() is False and venue.order_calls() == []
        assert any(t == alarm + ' (HL)' for t, _, _ in notes)
        assert not follower_guard.is_inflight(user['id']) and not loop._entry_lock.locked()
    finally:
        release.set()
        trade.cancel()
        await asyncio.sleep(0.05)


async def test_cancelling_the_entry_cancels_the_bounded_step(db, venue, creds, notes, fast_sleep, monkeypatch):
    user, signal = make_user(db, creds), make_signal(db)
    loop = htl.HostedTradingLoop(FakePool(db))
    release, cancelled = asyncio.Event(), []
    release.set()
    hang(monkeypatch, loop, 'claim', release, cancelled)
    trade = asyncio.ensure_future(loop.execute_trade(user, signal))
    await asyncio.sleep(0.05)
    trade.cancel()
    with pytest.raises(asyncio.CancelledError):
        await trade
    await asyncio.sleep(0.05)
    assert cancelled == ['claim'] and not loop._entry_lock.locked()


# ================================================================ B9: pins
async def test_not_entered_is_retried_until_it_lands(db, venue, creds, notes, fast_sleep):
    user, signal = make_user(db, creds), make_signal(db)
    db.fail_next += [('hle:not_entered', RuntimeError('db down'))] * 2
    venue.mids['ADA'] = 0.56
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop.execute_trade(user, signal) is False
    [row] = rows(db)
    assert (row['status'], row['entry_order_id']) == ('closed_manual', 'not-entered')
    assert len([1 for _, s, _ in db.log if 'hle:not_entered' in s]) == 3 and fast_sleep.count(1) == 2


async def test_an_entry_side_close_short_fill_proves_no_entry(db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, _ = guardian(db, venue)
    row = nr_row(db)
    venue.set_position(WALLET, 'ADA', 2000.0, 0.5)
    venue.add_fill(WALLET, 'ADA', 'B', 2000.0, 0.5, 'Close Short', venue.now_ms + 1000, 1)
    await g._refresh_marks(lane=True)
    pos = g._pos(venue._default_user_state(WALLET), 'ADA')
    user = {'user_id': 7, 'api_key': db.users[7]['api_key'], 'email': db.users[7]['email']}
    assert await g._prove_entry(user, WALLET, 'ADA', dict(row), pos) is False
    g._pool.shutdown(wait=False)
    assert db.positions[row['id']]['entry_order_id'] == 'pending-entry'


async def test_adoption_never_overwrites_a_recorded_leg_id(db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, _ = guardian(db, venue)
    row = nr_row(db, sl_order_id='9', tp_order_id='8')
    oids = [venue.add_order(WALLET, 'ADA', 'A', 4000, 0.45, 'Stop Market'),
            venue.add_order(WALLET, 'ADA', 'A', 4000, 0.55, 'Take Profit Limit')]
    await g._refresh_marks(lane=True)
    rec = follower_guard.rec_from_row(row, 'mark', bg.TP_TRIGGER_LIMIT)
    user = {'user_id': 7, 'api_key': db.users[7]['api_key'], 'email': db.users[7]['email']}
    live = dict(row, _ours={str(o) for o in oids})
    assert await g._adopt_row_legs(user, 'ADA', live, rec, None, g._legs(venue.orders(WALLET), 'ADA')) is False
    g._pool.shutdown(wait=False)
    stored = db.positions[row['id']]
    assert (stored['sl_order_id'], stored['tp_order_id']) == ('9', '8')
    assert (live['sl_order_id'], live['tp_order_id']) == ('9', '8')
    assert {str(o) for o in live['_extra_oids']} == {str(o) for o in oids}


# ================================================================ ADDENDUM 3
async def test_a_frozen_loop_is_not_a_hung_step(monkeypatch):
    """C1: the step blocks the loop past the bound and still needs a few turns when the timer fires."""
    async def step():
        await asyncio.sleep(0)
        time.sleep(0.15)
        for _ in range(3):
            await asyncio.sleep(0)
        return 'done'
    monkeypatch.setattr(htl, 'DB_STEP_TIMEOUT_S', 0.05)
    assert await htl._bounded(step()) == 'done'


@pytest.mark.parametrize('step', sorted(HUNG))
async def test_only_a_dedup_timeout_releases_the_delivery(step, db, venue, creds, notes, fast_sleep, monkeypatch):
    user, signal = make_user(db, creds), make_signal(db)
    loop = htl.HostedTradingLoop(FakePool(db))
    release = asyncio.Event()
    release.set()
    d = db.deliveries[signal['delivery_id']]
    with monkeypatch.context() as m:
        hang(m, loop, step, release, [])
        m.setattr(htl, 'DB_STEP_TIMEOUT_S', 0.05)
        assert await loop.execute_trade(user, signal) is False
    released = [1 for _, s, _ in db.log if 'hle:ack_release' in s]
    if step != 'dedup':
        assert released == [] and d['acknowledged'] is (step == 'pre_row')
        return
    assert released == [1] and (d['acknowledged'], d['acknowledged_at']) == (False, None)
    await loop.poll_and_execute()
    assert len(iocs(venue)) == 1


async def test_a_failed_release_after_a_dedup_timeout_still_alarms(db, venue, creds, notes, fast_sleep,
                                                                   monkeypatch):
    user, signal = make_user(db, creds), make_signal(db)
    loop = htl.HostedTradingLoop(FakePool(db))
    release = asyncio.Event()
    release.set()
    hang(monkeypatch, loop, 'dedup', release, [])
    monkeypatch.setattr(htl, 'DB_STEP_TIMEOUT_S', 0.05)
    db.fail_next.append(('hle:ack_release', RuntimeError('db down')))
    assert await loop.execute_trade(user, signal) is False
    assert venue.order_calls() == [] and db.errors('ENTRY_DEDUP_TIMEOUT')


async def test_the_pre_row_transaction_is_bounded_before_it_locks(db, venue, creds, notes, fast_sleep):
    """C2"""
    user, signal = make_user(db, creds), make_signal(db)
    assert await htl.HostedTradingLoop(FakePool(db)).execute_trade(user, signal) is True
    tags = [s.split()[1] for _, s, _ in db.log if s.startswith('/* hle:')]
    at_lock = tags.index('hle:lock')
    assert tags[at_lock - 2:at_lock] == ['hle:set_idle', 'hle:set_wait']


async def test_a_waiting_user_is_never_marked_in_flight(db, venue, creds, notes, fast_sleep, monkeypatch):
    """C3"""
    make_user(db, creds)
    nr_row(db, hl_coin='BTC', symbol='BTC/USDT')
    signal = make_signal(db)
    loop = htl.HostedTradingLoop(FakePool(db))
    marked = []
    monkeypatch.setattr(follower_guard, 'mark', lambda *a: marked.append(a))
    seen = never_claimed(db, signal)
    before = len(venue.calls)
    for _ in range(3):
        await loop.poll_and_execute()
    assert marked == [] and venue.calls[before:] == [] and set(seen) == {(False, None)}
    assert not [1 for _, s, _ in db.log if 'hle:ack' in s]
    assert len(db.errors('ENTRY_WAITING_FOR_ROW')) == 1
    assert [t for t, _, _ in notes if 'ENTRY_WAITING' in t] == ['ENTRY_WAITING_FOR_ROW (HL)']


@pytest.mark.parametrize('how', ['stale_id', 'short'])
@pytest.mark.parametrize('leg', ['sl', 'tp'])
async def test_a_bad_recorded_leg_id_is_replaced_by_the_covering_match(leg, how, db, venue, creds, notes,
                                                                       fast_sleep):
    """C4: the recorded leg is gone, or half size, while a match covers."""
    make_user(db, creds)
    g, world = guardian(db, venue)
    px, kind = {'sl': (0.45, 'Stop Market'), 'tp': (0.55, 'Take Profit Limit')}[leg]
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    short = venue.add_order(WALLET, 'ADA', 'A', 2000.0, px, kind) if how == 'short' else None
    sl = venue.add_order(WALLET, 'ADA', 'A', 4000.0, 0.45, 'Stop Market')
    tp = venue.add_order(WALLET, 'ADA', 'A', 4000.0, 0.55, 'Take Profit Limit')
    ids = {'sl': str(sl), 'tp': str(tp), leg: '9' if short is None else str(short)}
    our_legs(venue, nr_row(db, entry_order_id='555', sl_order_id=ids['sl'], tp_order_id=ids['tp']))
    world.advance(200)
    await tick(g, 'shadow')
    g._pool.shutdown(wait=False)
    [row] = rows(db)
    assert (row['status'], row['sl_order_id'], row['tp_order_id']) == ('open', str(sl), str(tp))
    assert resting(venue) == [sl, tp]
    assert exchange_calls(venue) == ([] if short is None else [('cancel', (WALLET, 'ADA', short))])
    [error] = db.errors('GUARDIAN_ROW_LEG_REPLACED')
    assert error['context']['leg'] == leg + '_order_id' and error['context']['oid'] == str(sl if leg == 'sl' else tp)


@pytest.mark.parametrize('how', ['stale_id', 'short'])
async def test_enforce_restores_a_row_that_names_its_covering_sl(how, db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    short = venue.add_order(WALLET, 'ADA', 'A', 2000.0, 0.45, 'Stop Market') if how == 'short' else None
    sl = venue.add_order(WALLET, 'ADA', 'A', 4000.0, 0.45, 'Stop Market')
    tp = venue.add_order(WALLET, 'ADA', 'A', 4000.0, 0.55, 'Take Profit Limit')
    our_legs(venue, nr_row(db, entry_order_id='555', sl_order_id='9' if short is None else str(short),
                           tp_order_id=str(tp)))
    world.advance(200)
    for _ in range(3):
        await tick(g, 'enforce')
        world.advance(31)
    g._pool.shutdown(wait=False)
    [row] = rows(db)
    assert (row['status'], row['sl_order_id'], row['tp_order_id']) == ('open', str(sl), str(tp))
    assert resting(venue) == [sl, tp]


async def test_an_oversized_duplicate_tp_is_not_recorded(db, venue, creds, notes, fast_sleep):
    """bg.decide wants the TP at the position's exact size: recording a larger one would never restore the row."""
    make_user(db, creds)
    g, world = guardian(db, venue)
    venue.set_position(WALLET, 'ADA', 2000.0, 0.5)
    sl = venue.add_order(WALLET, 'ADA', 'A', 2000.0, 0.45, 'Stop Market')
    venue.add_order(WALLET, 'ADA', 'A', 4000.0, 0.55, 'Take Profit Limit')
    tp = venue.add_order(WALLET, 'ADA', 'A', 2000.0, 0.55, 'Take Profit Limit')
    our_legs(venue, nr_row(db, entry_order_id='555', sl_order_id=str(sl), tp_order_id='9'))
    world.advance(200)
    await tick(g, 'shadow')
    g._pool.shutdown(wait=False)
    [row] = rows(db)
    assert (row['status'], row['tp_order_id']) == ('open', str(tp)) and resting(venue) == [sl, tp]


async def test_a_customers_own_stop_never_costs_the_position_ours(db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    theirs = venue.add_order(WALLET, 'ADA', 'A', 0.0, 0.45, 'Stop Market', position_tpsl=True)
    ours = venue.add_order(WALLET, 'ADA', 'A', 4000.0, 0.45, 'Stop Market')
    tp = venue.add_order(WALLET, 'ADA', 'A', 4000.0, 0.55, 'Take Profit Limit')
    our_legs(venue, nr_row(db, entry_order_id='555', sl_order_id='9', tp_order_id=str(tp)), theirs)
    world.advance(200)
    await tick(g, 'shadow')
    g._pool.shutdown(wait=False)
    [row] = rows(db)
    assert (row['status'], row['sl_order_id']) == ('open', str(ours))
    assert exchange_calls(venue) == [] and resting(venue) == [theirs, ours, tp]


async def own_stops_beside_the_customers(db, venue, creds, mode, ours, recorded):
    """The customer's whole-position stop and TP rest beside our stops [(size, level)]. recorded: an index into
    ours, or None for an id gone from the book. -> (row, their stop, our stops, tp) after three rounds."""
    make_user(db, creds)
    g, world = guardian(db, venue)
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    theirs = venue.add_order(WALLET, 'ADA', 'A', 0.0, 0.45, 'Stop Market', position_tpsl=True)
    sls = [venue.add_order(WALLET, 'ADA', 'A', qty, px, 'Stop Market') for qty, px in ours]
    tp = venue.add_order(WALLET, 'ADA', 'A', 4000.0, 0.55, 'Take Profit Limit')
    our_legs(venue, nr_row(db, entry_order_id='555', sl_order_id='9' if recorded is None else str(sls[recorded]),
                           tp_order_id=str(tp)), theirs)
    world.advance(200)
    for _ in range(3):
        await tick(g, mode)
        world.advance(31)
    g._pool.shutdown(wait=False)
    [row] = rows(db)
    return row, theirs, sls, tp


@pytest.mark.parametrize('mode', ['shadow', 'enforce'])
async def test_our_slightly_short_stop_is_kept_beside_the_customers_own(mode, db, venue, creds, notes, fast_sleep):
    row, theirs, [sl], tp = await own_stops_beside_the_customers(db, venue, creds, mode, [(3900.0, 0.45)], None)
    assert (row['status'], row['sl_order_id']) == ('open', str(sl))
    assert exchange_calls(venue) == [] and resting(venue) == [theirs, sl, tp]


async def test_shadow_keeps_every_stop_when_the_recorded_one_is_off_level(db, venue, creds, notes, fast_sleep):
    row, theirs, sls, tp = await own_stops_beside_the_customers(
        db, venue, creds, 'shadow', [(4000.0, 0.44), (4000.0, 0.45), (4000.0, 0.45)], 0)
    assert (row['status'], row['sl_order_id']) == ('needs_recovery', str(sls[0]))
    assert exchange_calls(venue) == [] and resting(venue) == [theirs, *sls, tp]
    assert db.errors('GUARDIAN_ROW_DUPLICATE_LEGS_NEEDED')


async def test_enforce_keeps_our_stop_at_the_level_not_the_moved_one(db, venue, creds, notes, fast_sleep):
    row, theirs, sls, tp = await own_stops_beside_the_customers(
        db, venue, creds, 'enforce', [(4000.0, 0.44), (4000.0, 0.45), (4000.0, 0.45)], 0)
    assert (row['status'], row['sl_order_id']) == ('open', str(sls[1]))
    assert resting(venue) == [theirs, sls[1], tp]


async def test_shadow_never_cancels_the_smaller_of_two_short_stops(db, venue, creds, notes, fast_sleep):
    row, theirs, sls, tp = await own_stops_beside_the_customers(
        db, venue, creds, 'shadow', [(1000.0, 0.45), (3000.0, 0.45)], None)
    assert (row['status'], row['sl_order_id']) == ('needs_recovery', str(sls[1]))
    assert exchange_calls(venue) == [] and resting(venue) == [theirs, *sls, tp]


async def test_a_full_size_recorded_leg_is_never_replaced(db, venue, creds, notes, fast_sleep):
    """C4 replaces a gone or short leg only: a moved full-size one keeps the guard."""
    make_user(db, creds)
    g, world = guardian(db, venue)
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    moved = venue.add_order(WALLET, 'ADA', 'A', 4000.0, 0.44, 'Stop Market')
    sl = venue.add_order(WALLET, 'ADA', 'A', 4000.0, 0.45, 'Stop Market')
    tp = venue.add_order(WALLET, 'ADA', 'A', 4000.0, 0.55, 'Take Profit Limit')
    our_legs(venue, nr_row(db, entry_order_id='555', sl_order_id=str(moved), tp_order_id=str(tp)))
    world.advance(200)
    await tick(g, 'shadow')
    g._pool.shutdown(wait=False)
    assert exchange_calls(venue) == [] and resting(venue) == [moved, sl, tp]
    [row] = rows(db)
    assert (row['status'], row['sl_order_id']) == ('needs_recovery', str(moved))
    assert db.errors('GUARDIAN_ROW_DUPLICATE_LEGS_NEEDED')


# ---------------------------------------------------------------- C6: pins
async def test_a_user_going_busy_stops_the_duplicate_cancel(db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    sls, tp = duplicate_bracket(db, venue)
    signal = db.add_signal('late')
    world.advance(200)

    def claimed_elsewhere(when, kind, sql):      # after the lane's own busy checks, as the legs are adopted
        if when == 'before' and 'hlg:row_sl' in sql:
            db.add_delivery(7, signal['id'], acknowledged_at=db.now())
    db.hook = claimed_elsewhere
    await tick(g, 'shadow')
    g._pool.shutdown(wait=False)
    assert exchange_calls(venue) == [] and resting(venue) == [sls[0], sls[1], tp]
    assert [r['status'] for r in rows(db)] == ['needs_recovery']


async def test_a_close_position_stop_is_not_adopted(db, venue, creds, notes):
    make_user(db, creds)
    g, _ = guardian(db, venue)
    row = nr_row(db)
    rec = follower_guard.rec_from_row(row, 'mark', bg.TP_TRIGGER_LIMIT)
    user = {'user_id': 7, 'api_key': db.users[7]['api_key'], 'email': db.users[7]['email']}
    leg = bg.Leg('77', 'sell', bg.STOP_MARKET, 4000.0, trigger=0.45, reduce_only=True, close_position=True)
    assert await g._adopt_row_legs(user, 'ADA', dict(row), rec, None, [leg]) is False
    g._pool.shutdown(wait=False)
    assert db.positions[row['id']]['sl_order_id'] is None


async def test_a_delivery_lost_before_the_pre_row_sends_no_ioc(db, venue, creds, notes, fast_sleep):
    user, signal = make_user(db, creds), make_signal(db)

    def lose(account, *a):
        db.deliveries[signal['delivery_id']].update(acknowledged=False, acknowledged_at=None)
        return NotImplemented
    venue.script('update_leverage', lose)
    assert await htl.HostedTradingLoop(FakePool(db)).execute_trade(user, signal) is False
    assert venue.order_calls() == [] and db.positions == {} and db.errors('ENTRY_PRE_ROW_FAILED')


async def test_a_recovery_update_matching_no_row_is_a_record_failure(db, venue, creds, notes):
    user, signal = make_user(db, creds), make_signal(db)
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop._record_unprotected_position(user, signal, 'ADA', 'BUY', 4000.0, 5.0, '1', 0.5,
                                                   row_id=999) is False
    assert [t for t, _, _ in notes] == ['NEEDS_RECOVERY_RECORD_FAILED (HL)']
    assert not db.errors('NEEDS_RECOVERY_RECORDED')


async def test_not_entered_failing_every_time_is_still_a_clean_refusal(db, venue, creds, notes, fast_sleep):
    user, signal = make_user(db, creds), make_signal(db)
    db.fail_next += [('hle:not_entered', RuntimeError('db down'))] * 3
    venue.mids['ADA'] = 0.56
    assert await htl.HostedTradingLoop(FakePool(db)).execute_trade(user, signal) is False
    assert venue.order_calls() == [] and db.errors('ENTRY_PRICE_PAST_LEVEL')
    assert not db.errors('TRADE_EXECUTION_ERROR')
    assert [(r['status'], r['entry_order_id']) for r in rows(db)] == [('needs_recovery', 'pending-entry')]


async def test_old_waiting_alarms_are_pruned(db, venue, creds, notes, monkeypatch):
    user, signal = make_user(db, creds), make_signal(db)
    loop = htl.HostedTradingLoop(FakePool(db))
    now = [0.0]
    monkeypatch.setattr(htl, '_mono', lambda: now[0])
    blocker = {'id': 1, 'status': 'needs_recovery', 'released': True}
    for delivery, at in ((1, 0.0), (2, htl.WAIT_ALARM_KEEP_S + 1)):
        now[0] = at
        await loop._report_blocked_entry(user, dict(signal, delivery_id=delivery), 'ADA', blocker)
    assert sorted(loop._waiting_alarmed) == [2]


# ---------------------------------------------------------------- the fakes match SQL by tag: pin the text
SQL_HASHES = {
    'SQL_ACK_DELIVERY':
        '4e8543a560f21bf45422b0fcb6796fcf7e51178c6f9b4a006acf2511462c61c3',
    'SQL_ACK_RELEASE':
        '7a689ec1df98fc4a46511cd9801f50e444e40fda81c78fcddb3665112bf690d4',
    'SQL_ACK_TOUCH':
        '220cd0617dadd5179d1177048f827f1ddffd48c381895e915079e963bdd34600',
    'SQL_ENTRY_BLOCKER':
        '6115c80a435d1c3d367506e43c020833aef7271832bc2e4c50c1879819084ece',
    'SQL_ENTRY_LOCK':
        '8df457e212727720a5bc9d82181ed75b3e3d8a25d7c7f3a5397e3e4720dae312',
    'SQL_CREDS':
        'cdf2f722df426d30332214e376f87c1f19c002c1e3787fc11211ce35a4a6edeb',
    'SQL_MASTER_CLOSED':
        'f477f385a60fe5322005132f81b977b0cefcd8f51a0ab819db407ff8b2e9ab1c',
    'SQL_NOT_ENTERED':
        '5dfa1f88abdde982af26602fc69768a52fa9483decef1ef38764438aff1513ab',
    'SQL_PRE_ROW':
        '1462d00a5aa99c326a6fa767295e14578c0449963977b76f28280d79c0332a9c',
    'SQL_PROMOTE':
        'a24c3eebbc72903adf24be8743e4b7ca7f46bb640a2b6ada4a811730fef6554b',
    'SQL_RECOVER':
        'e28a1a2254edd27aef3dd033929f5200c420b23056c1a3bc4d2891a9fed002b1',
    'SQL_ROW_ENTRY':
        '52c4d05fa3f6158efe2de85bed242e29452e8254809d04e13404dd8519dfcdb6',
    'SQL_SET_IDLE_TIMEOUT':
        'e21e0ba864f0adea5332be4ca7968e7d6dcd481b26920cc0e3debf79f4f1d2f3',
    'SQL_SET_LOCK_TIMEOUT':
        'a97052982fc386f22236013b1cb0d8bce5eb7789ad862459716f7e80ffa357df',
    'SQL_ENTRY_SOLD':
        'c45cc5203f86ae00fa75cb7114070a6ac13f3dbe76b9fd1ca8ff61f2f0682bf9',
    'SQL_OTHER_SLOT':
        '1e6f48bc7d08d4266b56592fea635152e5195baf898012bb393fc6c71b9578f2',
    'SQL_ACK_HOLD':
        'fd0b5990f294029cb044f2295f63364d4fb4b53df68dd92d4e49d36492c3570b',
    'SQL_HOLD_USED':
        '80096d5eef338a483849595755bdd577ec3127c53f640fbb9ba2f1dd65585aa8',
    'SQL_PENDING_HOLDS':
        '3a0fdfa6dcdc97b1b902e4ace6ffde517134d00984981e8211a77639a3e2dd64',
    'SQL_PRE_ROW_HOLD':
        'd47aae67fdbc6b4be0349e129a44e89094077d0aa0e86a2e4facb66e57490401',
    'SQL_WAITING_ROW':
        'cf726439dead0f0477ee0a391544dc63613684bc8c70135aab564b0142f6e6ee',
}


def test_entry_sql_is_unchanged():
    statements = {name: value for name, value in vars(htl).items()
                  if name.startswith('SQL_') and isinstance(value, str) and '/* hle:' in value}
    statements['SQL_ROW_ENTRY'] = pg.SQL_ROW_ENTRY
    got = {name: hashlib.sha256(' '.join(sql.split()).encode()).hexdigest() for name, sql in statements.items()}
    assert got == SQL_HASHES, ('entry SQL changed: run tests/test_entry_sql_pg.py on a real Postgres, then update '
                               'the hash in SQL_HASHES')


# ================================================================ M6: a filled entry the lane ends is billed once
def lane_case(case, enc):
    """A needs_recovery row whose entry filled: 'flat' (closed by hand since) or 'lane_close' (naked: the shadow
    lane market-closes it)."""
    venue = fake_hl.VENUE = fake_hl.FakeVenue()
    with hl_rate._lock:
        hl_rate._events.clear()
    follower_guard._inflight.clear()
    db = MonitorDB()
    make_user(db, enc)
    world = clock(db, venue)
    row = nr_row(db, signal_id=1)
    our_entry_fill(venue, row, 4000.0, 555)
    if case == 'flat':
        world.advance(20)
        venue.add_fill(WALLET, 'ADA', 'A', 4000.0, 0.47, 'Close Long', venue.now_ms, 998, 4000.0)
    else:
        venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    return db, venue, world, row


@pytest.mark.parametrize('case', ['flat', 'lane_close'])
async def test_a_lane_ended_row_is_billed_exactly_once_whatever_dies(case, creds, notes, fast_sleep):
    enc, n = _cached(creds), 0
    while True:
        n += 1
        db, venue, world, row = lane_case(case, enc)
        count = [0]

        def die(when, kind, label):
            count[0] += 1
            if count[0] == n:
                raise Kill()
        killed = False
        with tapped(db, venue, die):
            try:
                await recover(db, venue, 'shadow', world.t)
            except Kill:
                killed = True
        await recover(db, venue, 'shadow', world.t + timedelta(hours=1) if killed else world.t)
        await run_monitor(db)
        price = 0.47 if case == 'flat' else db.trades[0]['exit_price'] if db.trades else None
        assert [r['status'] for r in rows(db)] == ['closed'] and venue.szi(WALLET, 'ADA') == 0.0, n
        assert [(t['position_size'], t['entry_price'], t['exit_price']) for t in db.trades] == [(4000.0, 0.5, price)], n
        if not killed:
            break
    assert n > 30                                          # the lane's and the monitor's steps were really killed


async def test_a_flat_row_whose_entry_cannot_be_read_is_kept(creds, notes, fast_sleep):
    db, venue, world, row = lane_case('flat', _cached(creds))
    db.positions[row['id']]['entry_order_id'] = '555'
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))
    g, w = guardian(db, venue, world.t)
    for _ in range(6):
        w.advance(125)
        await tick(g, 'shadow')
    g._pool.shutdown(wait=False)
    assert [r['status'] for r in rows(db)] == ['needs_recovery'] and db.errors('GUARDIAN_ROW_ENTRY_UNREADABLE')
    assert db.trades == []


async def test_unreadable_fills_make_the_guardian_back_off(creds, notes, fast_sleep):
    db, venue, world, row = lane_case('flat', _cached(creds))
    db.positions[row['id']]['entry_order_id'] = '555'
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))
    g, w = guardian(db, venue, world.t)
    for _ in range(60):                                    # half an hour of 30 s ticks
        w.advance(30)
        await tick(g, 'shadow')
    g._pool.shutdown(wait=False)
    assert 0 < venue.names().count('user_fills_by_time') <= 8


# ---------------------------------------------------------------- M11, P1
@pytest.mark.parametrize('text,blocked', [('Order has expired', False), ('signature expired | rejected', False),
                                          ('User or API Wallet 0xabc does not exist.', True)])
async def test_only_hls_api_wallet_messages_stop_the_guardian(text, blocked, db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    await g._note_mutation_error({'user_id': 7, 'api_key': 'k', 'email': 'e'}, 'ADA', text)
    g._pool.shutdown(wait=False)
    assert (7 in g._cannot_trade_until) is blocked


@pytest.mark.parametrize('mode', MODES)
async def test_a_resting_stop_without_a_take_profit_is_not_closed(mode, db, venue, creds, notes, fast_sleep):
    make_user(db, creds)
    g, world = guardian(db, venue)
    sl = venue.add_order(WALLET, 'ADA', 'A', 4000.0, 0.45, 'Stop Market')
    nr_row(db, entry_order_id='555', sl_order_id=str(sl))
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    venue.script('order', reject('tp'))
    world.advance(200)
    await tick(g, mode)
    g._pool.shutdown(wait=False)
    assert venue.szi(WALLET, 'ADA') == 4000.0 and sl in resting(venue)
    if mode != 'enforce':                        # enforce keeps the row and goes on trying to place the TP
        assert [r['status'] for r in rows(db)] == ['open']
