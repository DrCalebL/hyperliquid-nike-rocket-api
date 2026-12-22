"""
Randomised (fixed seeds) check of parity 1.13 across the guardian, the CLOSE job and the monitor, driven in turns.

Our long or short entry (full, partial or never filled; row 'open' with its legs, or a 'pending-entry' pre-row), a
customer buying and selling before and after, our SL / TP / CLOSE firing (a CLOSE job may start 'deferred'), a customer closing by hand or crossing zero,
and reads that fail for a while and recover. Seeds run on the plain events ('plain'), and the first of them again with three
compound events added ('hard') that aim at the hard states: 'cc' (our share is crossed or flattened, the customer buys
back our side, a CLOSE job arrives), 'cu' (the same crossing with orderStatus down) and 'lc' (our SL is gone, the fills
are down, a CLOSE job arrives). Both are kept: each finds mistakes the other misses. Invariants (an oracle below works them out from the venue's fills):
 1. units sold by our orders never exceed what our entry filled;
 2. no customer order is cancelled by the service;
 3. once reads work again (enforce) what is left of our share has a stop;
 4. a filled entry ends with exactly one trade, of our entry's size, priced from our own exit fills and, for what a
    customer closed by hand, the time-ordered fills after our entry that are not ours;
 5. nothing is recorded for an entry that never filled;
 6. no exit order is larger than what is still ours on the coin (after a crossing: none), also while reads fail;
 7. with reads up (enforce) our share is never without its stop for more than NAKED_ROUNDS rounds in a row.

What the fake venue cannot express: partial fills of the entry across several orders, a fill list lagging behind
orderStatus, HL's own cancel of reduce-only orders (imitated here: at zero or a flip), funding / liquidations.
"""
import random

import pytest

from tests.fakes.fake_hl import creds, fast_sleep, venue  # noqa: F401  (pytest fixtures)
from tests.test_entry_kill_recovery import WALLET, tick
from tests.test_master_close import clog, loop, ro_guard  # noqa: F401
from tests.test_own_share_exit import _clean, check, db, make, notes, world_of  # noqa: F401

import hl_orders
import hl_rate
import hosted_trading_loop as htl
import position_monitor as pm

CASES = {'plain': 300, 'hard': 100}          # seeds per deck: about 40 s in all
ENTRY_OID = 500
REQUESTED = 1000.0
PLAIN = ('buy', 'sell', 'sell', 'fire', 'fire', 'hand_all', 'cross', 'close', 'down', 'up', 'wait')
DECKS = {'plain': PLAIN, 'hard': PLAIN + ('cc', 'cc', 'cu', 'cu', 'lc')}
NAKED_ROUNDS = 3
ENTRY_PX = 0.5
READS = ('user_fills_by_time', 'query_order_by_oid', 'query_order_by_cloid', 'user_state', 'frontend_open_orders')


class Case:
    def __init__(self, seed, db, venue, world, monkeypatch):
        self.rng = random.Random(seed)
        self.db, self.venue, self.world = db, venue, world
        rng = self.rng
        self.side = rng.choice(('BUY', 'SELL'))
        self.sign = 1 if self.side == 'BUY' else -1
        self.entry = rng.choice((REQUESTED, REQUESTED, 600.0, 0.0))
        self.status = 'needs_recovery' if not self.entry else rng.choice(('open', 'needs_recovery'))
        self.mode = rng.choice(('enforce', 'enforce', 'shadow', 'off'))
        self.sl_px, self.tp_px = (0.45, 0.55) if self.sign > 0 else (0.55, 0.45)
        self.theirs, self.oid = set(), 5000
        self.stale, self.oversent = 0.0, []
        self.down, self.naked = False, 0
        self.job = False
        self.log = ['seed %d %s entry %s %s %s' % (seed, self.side, self.entry, self.status, self.mode)]

    # ---------------- venue helpers
    def szi(self):
        return self.venue.szi(WALLET, 'ADA') * self.sign            # > 0: our side

    def customer(self, delta, px=None):
        """A customer's market order: delta > 0 buys on our side, < 0 sells (may cross zero)."""
        before = self.venue.szi(WALLET, 'ADA')
        after = before + delta * self.sign
        px = px or self.rng.choice((0.48, 0.5, 0.52))
        self.oid += 1
        self.world.advance(self.rng.randint(1, 30))
        side = 'B' if delta * self.sign > 0 else 'A'
        self.venue.add_fill(WALLET, 'ADA', side, abs(delta), px, 'x', self.venue.now_ms, self.oid, before)
        self.theirs.add(self.oid)
        self.venue.set_position(WALLET, 'ADA', after, 0.45)
        self.log.append('customer %+g -> %g @%s' % (delta, after * self.sign, px))
        self.hl_drops_reduce_only()

    def hl_drops_reduce_only(self):
        if self.szi() > 0:
            return
        for o in list(self.venue.orders(WALLET)):
            if o['reduceOnly']:
                self.venue.external_cancel(WALLET, o['oid'])

    def ours(self):
        """Order ids of OUR exit orders (by cloid)."""
        out = set()
        for oid, rec in self.venue.oid_orders.items():
            parts = hl_orders.parse_cloid(rec.get('cloid'))
            if parts is not None and parts.leg != hl_orders.Leg.ENTRY:
                out.add(oid)
        return out

    def fire(self):
        """One of our resting triggers fills, wholly or partly."""
        mine = self.ours()
        legs = [o for o in self.venue.orders(WALLET) if o['oid'] in mine and o['isTrigger']]
        if not legs or self.szi() <= 0:
            return
        leg = self.rng.choice(legs)
        left = float(leg['sz'])
        qty = min(self.szi(), left if self.rng.random() < 0.6 else min(left, 300.0))
        px = float(leg['triggerPx'])
        # SL and TP are two independent orders: a leg can fill after our share is already gone and before the service
        # could cancel it. That excess is the venue's, not an order the service sent too large (see watch_sends)
        self.stale += max(0.0, qty - max(0.0, self.entry - self.sold_by_us()))
        before = self.venue.szi(WALLET, 'ADA')
        self.world.advance(self.rng.randint(1, 30))
        self.venue.add_fill(WALLET, 'ADA', 'A' if self.sign > 0 else 'B', qty, px, 'x', self.venue.now_ms,
                            leg['oid'], before)
        self.venue._record(leg['oid'], WALLET, 'ADA', self.sign < 0, float(leg['origSz']), left - qty, px,
                           'open' if left - qty > 0 else 'filled', leg['cloid'])
        self.venue.set_position(WALLET, 'ADA', before - qty * self.sign, 0.45)
        if left - qty > 0:
            leg['sz'] = str(left - qty)
        else:
            self.venue.acct(WALLET)['orders'].remove(leg)
        self.log.append('fired %s %g -> %g' % (leg['orderType'], qty, self.szi()))
        self.hl_drops_reduce_only()

    def watch_sends(self):
        """Invariants 1 and 6 at the source: no exit order the service sends is larger than what is left of our entry
        on the coin."""
        def seen(account, coin, is_buy, sz, px, order_type, reduce_only=False):
            left = self.remaining()
            if is_buy != (self.sign > 0) and sz > left + 1e-6:
                self.oversent.append('%s %g with %g left' % (order_type, sz, left))
            return NotImplemented
        self.venue.script('order', seen)

    # ---------------- setup
    def setup(self):
        rng, venue, db = self.rng, self.venue, self.db
        before = rng.choice((0.0, 0.0, 500.0, 1500.0))
        if rng.random() < 0.3:                                 # an older position of theirs, closed before ours
            self.customer(400.0)
            self.customer(-400.0)
        if before:
            self.customer(before)
        self.world.advance(60)
        fields = dict(user_id=7, signal_id=1, side=self.side, quantity=self.entry or REQUESTED,
                      entry_fill_price=ENTRY_PX, status=self.status, exit_hint=None, close_fill_qty=None,
                      entry_cloids=True, opened_at=self.world.t, target_sl=self.sl_px, target_tp=self.tp_px,
                      entry_order_id=str(ENTRY_OID))
        if self.status == 'needs_recovery':
            fields.update(entry_order_id='pending-entry', quantity=REQUESTED, sl_order_id=None, tp_order_id=None)
        row = db.add_position(**fields)
        self.row_id = row['id']
        cloid = hl_orders.make_cloid(hl_orders.Leg.ENTRY, row['id'], 1)
        self.world.advance(1)
        if self.entry:
            start = venue.szi(WALLET, 'ADA')
            venue.add_fill(WALLET, 'ADA', 'B' if self.sign > 0 else 'A', self.entry, ENTRY_PX, 'x', venue.now_ms,
                           ENTRY_OID, start)
            venue.set_position(WALLET, 'ADA', start + self.entry * self.sign, 0.45)
        venue._record(ENTRY_OID, WALLET, 'ADA', self.sign > 0, REQUESTED, REQUESTED - self.entry, ENTRY_PX,
                      'filled' if self.entry else 'canceled', cloid)
        self.entry_tid = venue.next_oid()                       # fills after it are after our entry
        if self.status == 'open':
            for leg, key, px, kind in ((hl_orders.Leg.SL, 'sl_order_id', self.sl_px, 'Stop Market'),
                                       (hl_orders.Leg.TP, 'tp_order_id', self.tp_px, 'Take Profit Limit')):
                oid = venue.add_order(WALLET, 'ADA', 'A' if self.sign > 0 else 'B', self.entry, px, kind)
                c = hl_orders.make_cloid(leg, row['id'], 7)
                venue.orders(WALLET)[-1]['cloid'] = c
                venue._record(oid, WALLET, 'ADA', self.sign < 0, self.entry, self.entry, px, 'open', c)
                db.positions[row['id']][key] = str(oid)
        self.note = venue.add_order(WALLET, 'ADA', 'B' if self.sign > 0 else 'A', 50.0, 0.3, 'Limit',
                                    reduce_only=False)
        self.theirs.add(self.note)

    # ---------------- the oracle
    def exits(self):
        """Exit-side fills after our entry up to the first one that took the position to zero: (time, oid, sz, px)."""
        side = 'A' if self.sign > 0 else 'B'
        out = []
        fills = sorted(self.venue.acct(WALLET)['fills'], key=lambda f: (f['time'], f['tid']))
        for f in fills:
            if f['side'] != side or f['tid'] <= self.entry_tid:
                continue
            out.append((f['time'], f['oid'], float(f['sz']), float(f['px'])))
            start = float(f['startPosition']) * self.sign
            if start > 0 and start - float(f['sz']) <= 1e-6:
                return out, True
        return out, False

    def sold_by_us(self):
        mine = self.ours()
        return sum(float(f['sz']) for f in self.venue.acct(WALLET)['fills'] if f['oid'] in mine)

    def remaining(self):
        fills, crossed = self.exits()
        if not self.entry or crossed:
            return 0.0
        mine = self.ours()
        sold = sum(sz for _, oid, sz, _ in fills if oid in mine)
        return max(0.0, min(self.szi(), self.entry - sold))

    def expected_profit(self):
        fills, _ = self.exits()
        mine = self.ours()
        size = notional = 0.0
        for group in ([f for f in fills if f[1] in mine], [f for f in fills if f[1] not in mine]):
            for _, _, sz, px in group:
                take = min(sz, self.entry - size)
                size += take
                notional += take * px
        assert size == pytest.approx(self.entry), 'the case did not sell the whole entry'
        return (notional / size - ENTRY_PX) * self.sign * size

    def fail(self, why):
        return '%s\n  %s\n  errors %s' % (why, '\n  '.join(self.log),
                                          sorted({e['error_type'] for e in self.db.error_logs}))

    def check_safety(self):
        assert not self.oversent, self.fail('sent larger than our share: %s' % self.oversent)
        assert self.sold_by_us() <= self.entry + self.stale + 1e-6, self.fail(
            'we sold %s of %s' % (self.sold_by_us(), self.entry))
        cancelled = {a[2] for t, n, a in self.venue.calls if t == 'exchange' and n == 'cancel'}
        assert not cancelled & self.theirs, self.fail('a customer order was cancelled')

    def check_stop(self):
        """Invariant 7, once a round."""
        left = self.remaining() if self.mode == 'enforce' and not self.down else 0.0
        self.naked = self.naked + 1 if left and self.our_stops() < left - 1.0 else 0
        assert self.naked <= NAKED_ROUNDS, self.fail('%d rounds without a stop: %s of ours, stops %s'
                                                     % (self.naked, left, self.our_stops()))

    def our_leg_sizes(self):
        mine = self.ours()
        return [float(o['sz']) for o in self.venue.orders(WALLET) if o['oid'] in mine]

    def our_stops(self):
        side = 'A' if self.sign > 0 else 'B'
        return sum(float(o['sz']) for o in self.venue.orders(WALLET)
                   if o['orderType'] == 'Stop Market' and o['side'] == side and o['reduceOnly'])


@pytest.mark.parametrize('deck,seed', [(deck, seed) for deck, n in CASES.items() for seed in range(n)])
async def test_random_share(deck, seed, db, venue, make, loop, monkeypatch):
    g, world = world_of(db, venue)
    monkeypatch.setattr(htl, '_mono', lambda: world.mono)
    monkeypatch.setattr(pm, '_clock', lambda: world.mono)
    venue.mids['ADA'] = venue.marks['ADA'] = 0.5
    case = Case(seed, db, venue, world, monkeypatch)
    monkeypatch.setenv('GUARDIAN_MODE', case.mode)
    case.setup()
    case.watch_sends()
    rng = case.rng
    monitor = make()
    monitor._clock = lambda: world.mono

    async def drive(times=1, gap=None):
        for _ in range(times):
            turns = ['guardian', 'job', 'monitor']
            rng.shuffle(turns)
            for turn in turns:
                with hl_rate._lock:
                    hl_rate._events.clear()
                if turn == 'guardian':
                    await tick(g, case.mode, full=True)
                elif turn == 'job':
                    await loop.process_close_jobs()
                elif db.positions[case.row_id]['status'] == 'open':
                    await check(monitor, db, db.positions[case.row_id])
                case.check_safety()
            case.check_stop()
            world.advance(gap or rng.choice((35, 130, 300, 700)))

    def reads(down):
        venue._scripts.clear()
        case.watch_sends()
        case.down = down
        if down:
            names = rng.sample(READS, rng.randint(1, 3))
            for name in names:
                venue.script(name, lambda *a: ConnectionError('down'))
            case.log.append('down %s' % names)
        else:
            case.log.append('reads back')

    def break_read(name):
        venue.script(name, lambda *a: ConnectionError('down'))
        case.down = True

    def master_close(status):
        case.job = True
        mid = '%032x' % 9
        db.add_master_close(mid, side=case.side)
        db.add_job(case.row_id, 7, mid, status=status)

    try:
        for _ in range(rng.randint(1, 7)):
            event = rng.choice(DECKS[deck])
            if event == 'buy':
                case.customer(rng.choice((200.0, 1000.0)))
            elif event == 'sell' and case.szi() > 0:
                case.customer(-min(case.szi(), rng.choice((100.0, 500.0, 1000.0))))
            elif event == 'fire':
                case.fire()
            elif event == 'hand_all' and case.szi() > 0:
                case.customer(-case.szi())
            elif event == 'cross' and case.szi() > 0:
                case.customer(-case.szi() - 700.0)
                if rng.random() < 0.6:
                    case.customer(1700.0)                        # and back on our side
            elif event == 'close' and not case.job:
                # 'deferred': made while the row was needs_recovery; it runs once the lane has restored it to 'open'
                status = 'deferred' if case.status == 'needs_recovery' and rng.random() < 0.5 else 'pending'
                master_close(status)
                case.log.append('CLOSE job ' + status)
            elif event == 'cc' and not case.job and case.szi() > 0:
                case.customer(-case.szi() - rng.choice((0.0, 700.0)))
                case.customer(1700.0)
                master_close('pending')
                case.log.append('cc: CLOSE job after a crossing')
            elif event == 'lc' and not case.job and case.szi() > 0:
                for o in list(venue.orders(WALLET)):
                    if o['orderType'] == 'Stop Market':
                        venue.external_cancel(WALLET, o['oid'])
                break_read('user_fills_by_time')
                master_close('pending')
                case.log.append('lc: SL gone, fills down, CLOSE job')
            elif event == 'cu' and case.szi() > 0:
                case.customer(-case.szi())
                case.customer(1700.0)
                break_read('query_order_by_oid')
                case.log.append('cu: orderStatus down')
            elif event in ('down', 'up'):
                reads(event == 'down')
            await drive()

        reads(False)
        await drive(8, gap=700)
        left = case.remaining()
        if case.mode == 'enforce' and left:
            assert case.our_stops() >= left - 1.0, case.fail('%s of ours left, stops %s' % (left, case.our_stops()))
        if not left:
            assert not case.our_leg_sizes(), case.fail('our share is over, still resting: %s' % case.our_leg_sizes())
        elif case.mode == 'enforce' and case.szi() > left:
            assert max(case.our_leg_sizes()) <= left + 1.0, case.fail(
                'a leg of ours would sell theirs: %s over %s' % (case.our_leg_sizes(), left))
        # the customer flattens whatever is left: the books must close
        if case.szi() > 0:
            case.customer(-case.szi())
        elif case.szi() < 0:
            case.customer(-case.szi())
        await drive(8, gap=700)
        if not case.entry:
            assert db.trades == [], case.fail('a trade for an entry that never filled')
            return
        assert len(db.trades) == 1, case.fail('%d trades; row %s' % (len(db.trades), db.positions[case.row_id]))
        [trade] = db.trades
        assert trade['position_size'] == pytest.approx(case.entry), case.fail('size %s' % trade['position_size'])
        want = case.expected_profit()
        assert trade['profit_usd'] == pytest.approx(want, abs=0.02), case.fail(
            'profit %s, wanted %.2f' % (trade['profit_usd'], want))
    finally:
        g._pool.shutdown(wait=False)
