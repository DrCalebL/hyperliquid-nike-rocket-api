"""
Wave 3 T13: the BNB hold end to end. The real HostedTradingLoop, HLPositionGuardian and PositionMonitor share one
HoldDB and one fake venue; offers and CLOSEs go through the real endpoints (on SQLite, mirrored from and back into
HoldDB). One invariant checker runs after every step of every scenario.

Time: the service's clocks stay real; "later" shifts everything stored (database rows, venue fills and orders) into
the past and moves the in-process monotonic clocks forward by the same amount.
"""
import asyncio
import itertools
import os
import shutil
import time
from collections import Counter
from datetime import datetime, timedelta

import pytest
from cryptography.fernet import Fernet
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, delete, insert, select, text

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, err_status, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_hold import HoldDB, add_bnb, fire_stop, offer
from tests.fakes.fake_pool import FakePool
from tests.test_entry_kill_recovery import Kill, _clean, make_signal, make_user, tapped, wallet_of  # noqa: F401

import follower_endpoints as fe
import follower_guard
import follower_models as fm
import hl_rate
import hosted_trading_loop as htl
import order_utils
import position_guardian as pg
import position_monitor as pm

UID, WALLET = 7, wallet_of(7)
MTID, MTID2 = 'a' * 32, 'c' * 32
MASTER_KEY = 'test-master-key-t13'
CUSTOMER_OID = 9_000_000


async def cycle(loop):
    """One poll cycle, finished: also the hold leg when it runs as its own retained task (`_hold_task`)."""
    await loop.poll_and_execute()
    task = getattr(loop, '_hold_task', None)
    if task is not None and not task.done():
        await task


# Built by the master relay's own payload builder (massive-rocket-algos kraken_hold_relay.py, _hold_payload, at
# f58741f1) from Decimal leader fields; captured here because the gate never imports the other repository. The tests
# change only the ids, the times and (where a scenario says so) the kind.
RELAY_OFFER = {
    'master_trade_id': 'a' * 32, 'leader_trade_id': '1234567890123', 'action': 'BUY', 'symbol': 'BNB/USDT',
    'ref_entry': '600.0', 'stop_loss': '540.0', 'r_b': '0.02', 'n2': '1.0',
    'leader_entry_ms': 1790000000000, 'offer_ms': 1790000060000, 'offer_kind': 'entry', 'protocol': 'hold-1'}


@pytest.fixture(scope='module')
def schema(tmp_path_factory):
    path = tmp_path_factory.mktemp('e2e') / 'schema.db'
    engine = create_engine('sqlite:///%s' % path)
    fm.Base.metadata.create_all(engine)
    with engine.begin() as c:
        c.execute(text('CREATE UNIQUE INDEX ux_signals_master_trade_id ON signals(master_trade_id) '
                       'WHERE master_trade_id IS NOT NULL'))
    engine.dispose()
    return path


# ================================================================ the real endpoints over a mirror of HoldDB
class Endpoints:
    TABLES = (fm.User, fm.Signal, fm.SignalDelivery, fm.OpenPosition, fm.HoldSitout, fm.MasterClose, fm.CloseJob)

    def __init__(self, path, monkeypatch):
        self.engine = create_engine('sqlite:///%s' % path, connect_args={'check_same_thread': False})
        from sqlalchemy.orm import sessionmaker
        Session = sessionmaker(bind=self.engine)

        def get_db():
            s = Session()
            try:
                yield s
            finally:
                s.close()
        api = FastAPI()
        api.include_router(fe.router)
        api.dependency_overrides[fe.get_db] = get_db
        monkeypatch.setattr(fe, 'MASTER_API_KEY', MASTER_KEY)
        self.client = TestClient(api, raise_server_exceptions=False)
        self.wipe(offers=True)

    def wipe(self, offers=False):
        with self.engine.begin() as c:
            for model in reversed(self.TABLES + ((fm.HoldOffer,) if offers else ())):
                c.execute(delete(model.__table__))

    def _push(self, db):
        self.wipe()
        with self.engine.begin() as c:
            def put(model, row):
                cols = model.__table__.columns.keys()
                c.execute(insert(model.__table__).values(
                    {k: v for k, v in row.items() if k in cols and v is not None}))
            for u in db.users.values():
                put(fm.User, u)
            for s in db.signals.values():
                put(fm.Signal, dict({'action': 'BUY', 'symbol': 'ADA/USDT', 'entry_price': 0.5,
                                     'stop_loss': 0.45}, **s))
            for d in db.deliveries.values():
                put(fm.SignalDelivery, d)
            for p in db.positions.values():
                put(fm.OpenPosition, p)
            for (uid, mtid), reason in db.sitouts.items():
                put(fm.HoldSitout, {'user_id': uid, 'master_trade_id': mtid, 'reason': reason})
            for mc in db.master_closes.values():
                put(fm.MasterClose, mc)
            for job in db.close_jobs.values():
                put(fm.CloseJob, job)

    def _pull(self, db):
        with self.engine.connect() as c:
            def rows(model):
                return [dict(r) for r in c.execute(select(model.__table__)).mappings()]
            for s in rows(fm.Signal):
                if s['id'] not in db.signals:
                    db.signals[s['id']] = s
                    db._ids['signals'] = max(db._ids['signals'], s['id'])
            for d in rows(fm.SignalDelivery):
                if d['id'] not in db.deliveries:
                    db.deliveries[d['id']] = d
                    db._ids['deliveries'] = max(db._ids['deliveries'], d['id'])
            for o in rows(fm.HoldOffer):
                db.offers.setdefault((o['master_trade_id'], o['offer_ms']), o)
            for mc in rows(fm.MasterClose):
                db.master_closes.setdefault(mc['master_trade_id'], mc)
            for job in rows(fm.CloseJob):
                if job['position_id'] not in db.close_jobs:
                    db.close_jobs[job['position_id']] = job

    def post(self, db, path, body):
        self._push(db)
        r = self.client.post(path, json=body, headers={'X-Master-Key': MASTER_KEY})
        assert r.status_code == 200, (path, r.status_code, r.text)
        self._pull(db)
        return r.json()


# ================================================================ the world and its invariants
class World:
    """One database, one venue, one process (loop, guardian, monitor). Every actor step is followed by check()."""

    def __init__(self, ep, creds, monkeypatch, db=None, venue=None):
        self.ep, self.creds, self.mp = ep, creds, monkeypatch
        self.db = db or HoldDB()
        self.venue = venue or fake_hl.VENUE
        self.skew = 0.0
        self.customer_oids = set()
        self.customer_units = Counter()         # (wallet, coin)
        self.customer_orders = {}               # oid -> (wallet, the order as placed)
        self.leader_trades = {}                 # uid -> leader trade ids ever delivered
        self.naked_ok = False                   # only while the venue refuses every stop
        self.oids = itertools.count(CUSTOMER_OID)
        add_bnb(self.venue, 600.0)
        self.mp.setattr(htl, '_mono', self.mono)
        self.mp.setattr(pm, '_clock', self.mono)
        self.restart()

    def mono(self):
        return time.monotonic() + self.skew

    def restart(self):
        """A new process: nothing in memory survives, the database and the venue do."""
        follower_guard._inflight.clear()
        htl.unproven_sales.clear()
        self.clear_meter()
        self.venue._scripts.clear()
        self.loop = htl.HostedTradingLoop(FakePool(self.db))
        self.guardian = pg.HLPositionGuardian(FakePool(self.db))
        self.guardian._clock = self.mono

        async def sleep(seconds):
            self.skew += seconds
            await asyncio.sleep(0)
        self.guardian._sleep = sleep
        self.monitor = pm.PositionMonitor(FakePool(self.db))
        self.monitor._clock = self.mono
        real, self.monitor_errors = self.monitor.check_position, []

        async def checked(position):
            try:
                return await real(position)
            except Exception as e:              # check_all_positions swallows it
                self.monitor_errors.append(repr(e))
                raise
        self.monitor.check_position = checked

    @staticmethod
    def clear_meter():
        with hl_rate._lock:
            hl_rate._events.clear()

    def sync(self):
        self.clear_meter()
        self.venue.now_ms = int(time.time() * 1000)

    def advance(self, seconds):
        d, ms = timedelta(seconds=seconds), int(seconds * 1000)
        db = self.db
        tables = (db.users, db.signals, db.deliveries, db.positions, db.master_closes, db.close_jobs, db.offers)
        rows = [r for t in tables for r in t.values()] + db.error_logs + db.fills
        for row in rows:
            for key, value in row.items():
                if isinstance(value, datetime):
                    row[key] = value - d
        for r in db.deliveries.values():
            if r.get('offer_ms') is not None:
                r['offer_ms'] -= ms
        for a in self.venue.accounts.values():
            for f in a['fills']:
                f['time'] -= ms
            for o in a['orders']:
                o['timestamp'] -= ms
        for o in self.venue.oid_orders.values():
            o['timestamp'] -= ms
        for flat in self.guardian._flat.flat.values():      # the guardian's memory of "flat since" ages too
            flat['first_ts'] -= seconds
        self.skew += seconds

    # ---------- the actors ----------
    async def poll(self):
        self.sync()
        await cycle(self.loop)
        self.check('poll')

    async def guard(self):
        self.sync()
        g = self.guardian
        mode = follower_guard.guardian_mode(pg.MODES)
        await g._lane_tick(mode)
        self.clear_meter()
        if mode != 'off':
            g._just_entered = {}
            await g._pass(mode != 'enforce', 0, g._clock() + 240.0)
        self.check('guardian')

    async def watch(self):
        self.sync()
        await self.monitor.check_all_positions()
        assert not self.monitor_errors, self.monitor_errors
        self.check('monitor')

    async def round(self, seconds=200):
        self.advance(seconds)
        await self.poll()
        await self.guard()
        await self.watch()

    # ---------- the world outside the service ----------
    def user(self, uid=UID):
        return make_user(self.db, self.creds, uid)

    def offer(self, mtid=MTID, leader=None, kind='entry'):
        self.sync()
        now = self.venue.now_ms
        leader = leader or 'L-' + mtid[:4]
        out = self.ep.post(self.db, '/api/broadcast-hold', dict(
            RELAY_OFFER, master_trade_id=mtid, leader_trade_id=leader, leader_entry_ms=now - 60_000, offer_ms=now,
            offer_kind=kind))
        if out.get('delivered_to'):
            for d in self.db.deliveries.values():
                if d.get('offer_ms') == now:
                    self.leader_trades.setdefault(d['user_id'], set()).add(leader)
        return out

    def close(self, mtid=MTID, side='BUY', symbol='BNB/USDT', reason='leader_exit'):
        self.sync()
        return self.ep.post(self.db, '/api/broadcast-close', {
            'protocol': 2, 'action': 'CLOSE', 'master_trade_id': mtid, 'symbol': symbol, 'side': side,
            'reason': reason, 'master_closed_ms': self.venue.now_ms})

    def customer_fill(self, coin, side, qty, px, uid=UID):
        self.sync()
        wallet, oid = wallet_of(uid), next(self.oids)
        sign = 1 if side == 'B' else -1
        before = self.venue.szi(wallet, coin)
        self.customer_oids.add(oid)
        self.venue.add_fill(wallet, coin, side, qty, px, 'x', self.venue.now_ms, oid, before)
        self.venue.set_position(wallet, coin, round(before + sign * qty, 8), px)
        self.customer_units[wallet, coin] += sign * qty

    def customer_order(self, coin, side, qty, trigger, uid=UID, kind='Stop Market'):
        self.sync()
        wallet, oid = wallet_of(uid), next(self.oids)
        self.venue.add_order(wallet, coin, side, qty, trigger, kind, oid=oid)
        self.venue._record(oid, wallet, coin, side == 'B', qty, qty, trigger, 'open', None)    # HL knows it too
        self.customer_oids.add(oid)
        self.customer_orders[oid] = (wallet, dict(self.venue.orders(wallet, coin)[-1]))

    def fire(self, coin, px, uid=UID, kind='Stop'):
        self.sync()
        [order] = self.ours(coin, uid, kind)
        fire_stop(self.venue, wallet_of(uid), order['oid'], px)

    # ---------- reads ----------
    def ours(self, coin, uid=UID, kind='Stop'):
        return [o for o in self.venue.orders(wallet_of(uid), coin)
                if o['oid'] not in self.customer_oids and o['orderType'].startswith(kind)]

    def units(self, wallet, coin):
        """What the service's own orders bought and not yet sold, from the venue's fills."""
        return round(sum(float(f['sz']) * (1 if f['side'] == 'B' else -1)
                         for f in self.venue.acct(wallet)['fills']
                         if f['coin'] == coin and f['oid'] not in self.customer_oids), 8)

    def iocs(self, coin, uid=UID):
        return [a for a in self.venue.order_calls()
                if a[0] == wallet_of(uid) and a[1] == coin and 'limit' in a[5] and not a[6]]

    def sells(self, coin, uid=UID):
        return [a for a in self.venue.order_calls()
                if a[0] == wallet_of(uid) and a[1] == coin and 'limit' in a[5] and a[6]]

    def rows(self, coin=None, uid=UID):
        return [r for r in self.db.positions.values()
                if r['user_id'] == uid and (coin is None or r['hl_coin'] == coin)]

    def one_open(self, coin, uid=UID):
        [row] = [r for r in self.rows(coin, uid) if r['status'] == 'open']
        return row

    def assert_covered(self, coin, qty, stop, uid=UID):
        row = self.one_open(coin, uid)
        [sl] = self.ours(coin, uid)
        assert float(sl['triggerPx']) == stop and float(sl['origSz']) >= qty and sl['reduceOnly']
        assert str(sl['oid']) == str(row['sl_order_id'])
        assert self.units(wallet_of(uid), coin) == pytest.approx(qty)
        return row

    def assert_flat(self, coin, uid=UID, customer=0.0):
        wallet = wallet_of(uid)
        assert self.units(wallet, coin) == 0 and self.venue.szi(wallet, coin) == pytest.approx(customer)
        assert not [o for o in self.venue.orders(wallet, coin) if o['oid'] not in self.customer_oids]
        assert not [r for r in self.rows(coin, uid) if r['status'] in ('open', 'needs_recovery')]

    # ---------- the invariants ----------
    def check(self, step):
        for uid, u in self.db.users.items():
            wallet = u['hl_wallet_address']
            for coin in ('ADA', 'BNB'):
                units, szi = self.units(wallet, coin), self.venue.szi(wallet, coin)
                mine = self.customer_units[wallet, coin]
                assert units >= -1e-9, (step, coin, 'the service sold more than it bought', units)
                assert szi == pytest.approx(units + mine), (step, coin, 'a customer unit was touched', szi, units)
                live = [r for r in self.rows(coin, uid) if r['status'] in ('open', 'needs_recovery')]
                assert len(live) <= 1, (step, coin, 'two active rows', live)
                assert units <= 0 or live, (step, coin, 'units of ours with no active row', units)
                for row in live:
                    if row['status'] != 'open' or units <= 0 or self.naked_ok:
                        continue
                    cover = [o for o in self.ours(coin, uid) if o['side'] == 'A' and o['reduceOnly']
                             and float(o['triggerPx']) == row['target_sl'] and float(o['origSz']) >= units - 1e-9]
                    assert cover, (step, coin, 'open row without a covering stop', self.venue.orders(wallet, coin))
        for oid, (wallet, placed) in self.customer_orders.items():
            now = [o for o in self.venue.orders(wallet) if o['oid'] == oid]
            assert now and dict(now[0], timestamp=0) == dict(placed, timestamp=0), (step, 'foreign order touched', oid)
        cancelled = {a[2] for t, n, a in self.venue.calls if t == 'exchange' and n == 'cancel'}
        assert not cancelled & self.customer_oids, (step, 'cancel sent for a customer order')
        ended = Counter((r['user_id'], r['signal_id']) for r in self.db.positions.values()
                        if r['status'] not in ('open', 'needs_recovery'))
        trades = Counter((t['user_id'], t['signal_id']) for t in self.db.trades)
        sig_ids = {s['id']: s for s in self.db.signals.values()}
        for (uid, sig), n in trades.items():
            rows = sum(c for (u, s), c in ended.items() if u == uid and (s == sig or str(s) == str(sig)
                       or (sig_ids.get(s) or {}).get('signal_id') == sig))
            assert n <= rows, (step, 'more trades than ended rows', uid, sig, n, rows)
        assert len({t['trade_id'] for t in self.db.trades}) == len(self.db.trades), (step, 'trade billed twice')
        leaders = Counter((r['user_id'], sig_ids[r['signal_id']].get('hold_leader_trade_id'))
                          for r in self.db.positions.values()
                          if r.get('kind') == 'hold' and r['entry_order_id'] != 'not-entered')
        assert all(n == 1 for n in leaders.values()), (step, 'two entries for one leader trade', leaders)
        for uid in self.db.users:
            assert len(self.iocs('BNB', uid)) <= len(self.leader_trades.get(uid, ())), (step, 'extra BNB IOC')
        assert not self.db.errors('GUARDIAN_EXCEPTION'), (step, self.db.errors('GUARDIAN_EXCEPTION'))


@pytest.fixture
def ep(tmp_path, schema, monkeypatch):
    shutil.copy(schema, tmp_path / 'ep.db')
    return Endpoints(tmp_path / 'ep.db', monkeypatch)


@pytest.fixture(autouse=True)
def _on(monkeypatch, creds, notes, fast_sleep):
    monkeypatch.setenv('HOLD_ENABLED', '1')
    monkeypatch.setenv('GUARDIAN_MODE', 'enforce')
    monkeypatch.setenv('HOLD_USER_ALLOWLIST', '*')
    monkeypatch.delenv('HOLD_SIZE_SCALE', raising=False)
    monkeypatch.setattr(pm, 'cipher', Fernet(os.environ['CREDENTIALS_ENCRYPTION_KEY'].encode()))

    async def notify(title, details, level='warning'):
        notes.append((title, level, details))
        return True
    for mod in (pm, order_utils):
        monkeypatch.setattr(mod, 'notify_admin', notify)


@pytest.fixture
def w(venue, ep, creds, monkeypatch):
    world = World(ep, creds, monkeypatch)
    world.user()
    yield world
    world.guardian._pool.shutdown(wait=False)


async def enter_hold(w, mtid=MTID, **kw):
    w.offer(mtid, **kw)
    await w.poll()
    w.assert_covered('BNB', 3.333, 540.0)
    return w.one_open('BNB')


async def enter_ada(w):
    make_signal(w.db, uid=UID)
    await w.poll()
    return w.one_open('ADA')


def dies_at(here):
    """A tape function: from the first point `here` matches, every statement and venue call dies (the process is
    gone, so no handler on the way out can still do anything)."""
    dead = []

    def point(*p):
        if dead or here(*p):
            dead.append(p)
            raise Kill()
    return point


# ================================================================ scenarios
async def test_s1_offer_entry_ada_beside_it_ada_tp_then_leader_exit(w):
    row = await enter_hold(w)
    assert row['target_tp'] is None and row['tp_order_id'] is None and w.ours('BNB', kind='Take') == []
    await w.round()
    ada = await enter_ada(w)
    qty = w.units(WALLET, 'ADA')
    assert qty > 0 and w.ours('ADA') and w.ours('ADA', kind='Take')
    await w.round()
    w.fire('ADA', 0.55, kind='Take')
    await w.round()
    assert ada['status'] == 'closed' and [t['exit_type'] for t in w.db.trades] == ['TP']
    w.assert_flat('ADA')
    w.assert_covered('BNB', 3.333, 540.0)
    w.venue.mids['BNB'] = w.venue.marks['BNB'] = 640.0
    assert w.close()['followers_matched'] == 1
    await w.poll()
    await w.round()
    assert [t['exit_type'] for t in w.db.trades] == ['TP', 'LEADER'] and row['status'] == 'closed'
    w.assert_flat('BNB')
    assert w.venue.orders(WALLET) == [] and w.db.job(row['id'])['status'] == 'done' and not w.db.sitouts


async def test_s2_a_missed_offer_is_made_again_on_a_five_day_old_signal(w):
    w.offer()
    w.advance(20 * 60)                                    # the loop was down
    await w.poll()
    assert w.venue.order_calls() == []
    w.advance(5 * 86400)
    w.venue.mids['BNB'] = w.venue.marks['BNB'] = 630.0
    assert w.offer(kind='reoffer')['delivered_to'] == 1 and len(w.db.signals) == 1
    await w.poll()
    w.assert_covered('BNB', 2.222, 540.0)
    await w.round()
    assert len(w.iocs('BNB')) == 1


async def test_s3_a_stopped_hold_is_not_re_entered_but_a_new_leader_trade_is(w):
    row = await enter_hold(w)
    await w.round()
    w.fire('BNB', 540.0)
    await w.round()
    assert row['status'] == 'closed' and [t['exit_type'] for t in w.db.trades] == ['SL']
    assert w.db.sitouts == {(UID, MTID): 'STOPPED_OUT'}
    w.advance(20 * 60)
    assert w.offer(kind='reoffer')['delivered_to'] == 0
    await w.round()
    assert len(w.iocs('BNB')) == 1
    w.assert_flat('BNB')
    assert w.offer(MTID2)['delivered_to'] == 1
    await w.poll()
    w.assert_covered('BNB', 3.333, 540.0)
    assert len(w.iocs('BNB')) == 2 and len(w.db.trades) == 1


async def test_s4_a_close_that_commits_between_claim_and_pre_row_stops_the_entry(w):
    w.offer()
    fired = []

    def hook(when, kind, sql):
        if when == 'after' and 'hle:ack_hold' in sql and not fired:
            fired.append(True)
            w.close()
    w.db.hook = hook
    await w.poll()
    w.db.hook = None
    assert fired and w.venue.order_calls() == [] and w.rows('BNB') == []
    await w.round()
    assert w.offer(kind='reoffer').get('skipped') == 'HOLD_ALREADY_CLOSED'
    await w.round()
    assert w.venue.order_calls() == []


@pytest.mark.parametrize('mode', ['off', 'shadow', 'enforce'])
async def test_s5_a_kill_after_the_stop_before_the_promotion_restores_and_sells_nothing(w, monkeypatch, mode):
    w.offer()

    with tapped(w.db, w.venue, dies_at(lambda when, kind, label: 'hle:promote' in label)):
        try:
            await cycle(w.loop)
        except Kill:
            pass
    [row] = w.rows('BNB')
    assert row['status'] == 'needs_recovery' and w.ours('BNB')
    monkeypatch.setenv('GUARDIAN_MODE', mode)
    w.restart()
    for _ in range(3):
        await w.round()
    w.assert_covered('BNB', 3.333, 540.0)
    assert w.sells('BNB') == [] and len(w.iocs('BNB')) == 1


async def test_s6_a_stop_rejected_three_times_is_retried_and_the_hold_never_sold(w):
    await enter_hold(w)
    await w.round()
    w.venue.external_cancel(WALLET, w.ours('BNB')[0]['oid'])
    w.naked_ok = True
    w.venue.script('order', lambda a, c, b, sz, px, ot, ro: err_status('rejected') if 'trigger' in ot
                   else NotImplemented, times=3)
    for _ in range(3):
        w.advance(200)
        await w.guard()
        await w.watch()
        assert w.one_open('BNB') and w.sells('BNB') == []
    assert w.db.errors('GUARDIAN_HOLD_SL_REPLACE_FAILED')
    w.naked_ok = False
    w.advance(200)
    await w.guard()
    w.assert_covered('BNB', 3.333, 540.0)
    assert w.sells('BNB') == [] and w.db.trades == []


async def test_s7_unreadable_fills_at_leader_exit_still_close_on_a_full_stop(w):
    row = await enter_hold(w)
    await w.round()
    w.venue.script('user_fills_by_time', lambda *a: TimeoutError('read timed out'))
    w.close()
    await w.poll()
    assert w.venue.szi(WALLET, 'BNB') == 0 and w.db.job(row['id'])['status'] == 'done' and w.ours('BNB') == []
    w.venue._scripts.clear()
    await w.round()
    assert [t['exit_type'] for t in w.db.trades] == ['LEADER'] and row['status'] == 'closed'


async def test_s8_the_customers_own_bnb_stays(w):
    row = await enter_hold(w)
    w.customer_fill('BNB', 'B', 2.0, 610.0)
    w.customer_order('BNB', 'A', 2.0, 500.0)
    await w.round()
    w.close()
    await w.poll()
    for _ in range(3):
        await w.round()
    assert w.venue.szi(WALLET, 'BNB') == pytest.approx(2.0) and w.units(WALLET, 'BNB') == 0
    assert row['status'] == 'closed' and [t['exit_type'] for t in w.db.trades] == ['LEADER']
    assert w.db.trades[0]['position_size'] == pytest.approx(3.333)
    assert len(w.venue.orders(WALLET, 'BNB')) == 1


async def test_s9_a_failed_close_is_armed_again_an_hour_later(w):
    row = await enter_hold(w)
    await w.round()
    w.venue.script('order', lambda a, c, b, sz, px, ot, ro: err_status('could not immediately match')
                   if 'limit' in ot and ro else NotImplemented)
    w.close()
    for _ in range(12):
        w.advance(60)
        await w.poll()
        if w.db.job(row['id'])['status'] == 'failed':
            break
    assert w.db.job(row['id'])['status'] == 'failed'
    w.assert_covered('BNB', 3.333, 540.0)
    w.venue._scripts.clear()
    w.advance(30 * 60)
    await w.poll()
    assert w.db.job(row['id'])['status'] == 'failed'
    w.advance(31 * 60)
    await w.poll()
    assert w.db.job(row['id'])['status'] == 'done'
    await w.round()
    w.assert_flat('BNB')
    assert [t['exit_type'] for t in w.db.trades] == ['LEADER']


async def test_s9_a_side_mismatch_is_never_armed_again(w):
    row = await enter_hold(w)
    await w.round()
    w.close(side='SELL')
    await w.poll()
    for _ in range(3):
        await w.round(2 * 3600)
    job = w.db.job(row['id'])
    assert job['status'] == 'failed' and job['last_error'].startswith('FAIL_SIDE_MISMATCH')
    assert w.sells('BNB') == []
    w.assert_covered('BNB', 3.333, 540.0)


async def test_s10_an_old_delivery_and_an_earlier_customer_sale_are_not_our_exit(w):
    w.venue.mids['BNB'] = w.venue.marks['BNB'] = 543.0      # too near the stop: the delivery is used up
    w.offer()
    await w.poll()
    assert w.venue.order_calls() == [] and [d['acknowledged'] for d in w.db.deliveries.values()] == [True]
    w.advance(600)
    w.customer_fill('BNB', 'B', 2.0, 600.0)
    w.advance(60)
    w.customer_fill('BNB', 'A', 2.0, 700.0)                 # the customer's own trade, before ours
    w.advance(3 * 3600)
    w.venue.mids['BNB'] = w.venue.marks['BNB'] = 600.0
    w.offer(kind='reoffer')
    await w.poll()
    row = w.assert_covered('BNB', 3.333, 540.0)
    row.update(entry_order_id='unknown-after-exception', entry_cloids=None)   # the monitor must anchor on the delivery
    w.advance(300)
    w.fire('BNB', 540.0)
    for _ in range(3):
        await w.round()
    assert [(t['exit_type'], t['exit_price']) for t in w.db.trades] == [('SL', 540.0)]


async def test_s11_an_unresolved_bnb_close_does_not_stop_the_ada_stop_repair(w):
    row = await enter_hold(w)
    await w.round()
    await enter_ada(w)
    await w.round()
    w.venue.script('order', lambda a, c, b, sz, px, ot, ro: TimeoutError('read timed out')
                   if c == 'BNB' and 'limit' in ot and ro else NotImplemented)
    w.close()
    await w.poll()
    assert w.db.job(row['id'])['pending_cloid']
    [ada_sl] = w.ours('ADA')
    w.venue.external_cancel(WALLET, ada_sl['oid'])
    w.advance(200)
    await w.guard()
    [new_sl] = w.ours('ADA')
    assert new_sl['oid'] != ada_sl['oid'] and float(new_sl['triggerPx']) == 0.45
    assert w.db.job(row['id'])['pending_cloid'] and w.ours('BNB')


@pytest.mark.parametrize('name, value', [('HOLD_ENABLED', '0'), ('GUARDIAN_MODE', 'shadow'), ('GUARDIAN_MODE', 'off')])
async def test_s12_switched_off_no_entry_but_the_stop_stays_and_close_runs(w, monkeypatch, name, value):
    row = await enter_hold(w)
    w.user(8)
    w.offer(kind='reoffer')                                 # delivered to user 8 before the switch
    monkeypatch.setenv(name, value)
    for _ in range(2):
        await w.round()
    assert w.rows(uid=8) == [] and w.iocs('BNB', 8) == []
    assert w.offer(MTID2).get('skipped') == 'HOLD_DISABLED'
    w.assert_covered('BNB', 3.333, 540.0)
    w.close()
    await w.poll()
    await w.round()
    w.assert_flat('BNB')
    assert w.db.job(row['id'])['status'] == 'done' and len(w.db.trades) == 1


# ================================================================ the hold kill matrix
async def _kill_world(ep, creds, monkeypatch, beside_ada):
    follower_guard._inflight.clear()
    venue = fake_hl.VENUE = fake_hl.FakeVenue()
    ep.wipe(offers=True)
    w = World(ep, creds, monkeypatch, db=HoldDB(), venue=venue)
    w.user()
    if beside_ada:
        await enter_ada(w)
        w.advance(3600)
    w.sync()
    offer(w.db, UID, MTID, venue.now_ms, 600.0, 540.0, 0.02, 1.0)
    w.db.signals[max(w.db.signals)]['hold_leader_trade_id'] = 'L-' + MTID[:4]
    w.leader_trades[UID] = {'L-' + MTID[:4]}
    return w


def _end_problem(w, beside_ada):
    units = w.units(WALLET, 'BNB')
    live = [r for r in w.rows('BNB') if r['status'] in ('open', 'needs_recovery')]
    stops = w.ours('BNB')
    if units > 0:
        if [r['status'] for r in live] != ['open'] or len(stops) != 1:
            return 'units %s, rows %s, stops %d' % (units, [r['status'] for r in live], len(stops))
    elif live or stops:
        return 'flat with rows %s, stops %d' % ([(r['status'], r['entry_order_id']) for r in live], len(stops))
    if beside_ada and not (w.one_open('ADA') and len(w.ours('ADA')) == 1 and w.units(WALLET, 'ADA') > 0):
        return 'the ADA trade changed'


@pytest.mark.parametrize('beside_ada', [False, True])
async def test_a_kill_at_every_step_of_a_hold_entry_ends_safe(ep, venue, creds, monkeypatch, beside_ada):
    points = []
    w = await _kill_world(ep, creds, monkeypatch, beside_ada)
    with tapped(w.db, w.venue, lambda *p: points.append(p)):
        await cycle(w.loop)
    w.check('clean run')
    w.assert_covered('BNB', 3.333, 540.0)
    w.guardian._pool.shutdown(wait=False)
    assert len(points) > 40
    bad = []
    for n, point in enumerate(points):
        w = await _kill_world(ep, creds, monkeypatch, beside_ada)
        count = itertools.count()
        with tapped(w.db, w.venue, dies_at(lambda *p: next(count) == n)):
            try:
                await cycle(w.loop)
            except Kill:
                pass
        try:
            w.restart()
            for _ in range(8):
                w.advance(200)
                await w.guard()
                await w.watch()
                await w.poll()
                if not any(r['status'] == 'needs_recovery' for r in w.rows()):
                    break
            problem = _end_problem(w, beside_ada)
            never = not any(float(f['sz']) for f in w.venue.acct(WALLET)['fills'] if f['coin'] == 'BNB')
            if not problem and never:
                w.advance(1000)
                w.offer(kind='reoffer')
                await w.poll()
                await w.guard()
                if w.units(WALLET, 'BNB') <= 0:
                    problem = 'never entered and not offered again: rows %s' % [
                        (r['status'], r['entry_order_id']) for r in w.rows('BNB')]
                else:
                    problem = _end_problem(w, beside_ada)
        except AssertionError as e:
            problem = 'invariant: %s' % str(e)[:300]
        finally:
            w.guardian._pool.shutdown(wait=False)
        if problem:
            bad.append('kill=%d %s: %s' % (n, point, problem))
    assert not bad, '%d of %d kill points failed:\n%s' % (len(bad), len(points), '\n'.join(bad[:15]))
