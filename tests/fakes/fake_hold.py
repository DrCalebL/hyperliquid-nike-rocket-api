"""
Offline pieces for the BNB hold tests (wave 3 plan 2.5 / T0). The hle: / hlg: / t1c: statements of the hold are
handled by fake_pool.FakeDB and fake_close.CloseDB (the ADA path issues some of them too); HoldDB adds the offers
table and the position monitor's statements, so one database serves the loop, the guardian and the monitor.
"""
import re
from datetime import timedelta

from tests.fakes.fake_close import CloseDB
from tests.fakes.fake_pool import row_for

BNB_MARGIN_TABLE = 51               # ids under 50 mean one tier at maxLeverage, so a tiered table has a higher one


class HoldDB(CloseDB):
    def __init__(self):
        super().__init__()
        self.offers = {}            # (master_trade_id, offer_ms) -> hold_offers row
        self.fills = []             # position_fills rows

    # ---------- routing ----------
    def run(self, verb, sql, args):
        s = ' '.join(sql.split())
        tag = re.match(r'/\* mon:(\w+) \*/', s)
        if tag:
            handler = getattr(self, '_mon_' + tag.group(1))
        elif 'position_fills' in s.split(' WHERE ')[0]:
            handler = self._position_fills
        elif s.startswith('SELECT op.id') and 'FROM open_positions op JOIN follower_users u' in s:
            handler = self._open_positions
        else:
            return super().run(verb, sql, args)
        self.log.append((verb, s, args))
        for i, (needle, exc) in enumerate(self.fail_next):
            if needle in s:
                del self.fail_next[i]
                raise exc
        self._mon_sql = s
        return handler(args)

    # ---------- position_monitor ----------
    def _open_positions(self, args):
        out = []
        for r in self.positions.values():
            if r['status'] != 'open':
                continue
            u = self.users[r['user_id']]
            out.append(dict(row_for(r, self._mon_sql), user_api_key=u['api_key'],
                            hl_private_key_encrypted=u['hl_private_key_encrypted'],
                            hl_wallet_address=u['hl_wallet_address'], fee_tier=u.get('fee_tier')))
        return out

    def _mon_close(self, args):
        return self._mon_end((args[0], 'closed'))

    def _mon_end(self, args):
        r = self.positions.get(args[0])
        if r is None or r['status'] != 'open':
            return None
        self._change(r, status=args[1], last_fill_at=self.now())
        return r['id']

    def _mon_trade(self, args):
        if any(t['trade_id'] == args[2] for t in self.trades):
            return None
        self._insert_trade('fetchval', '', args)
        row = self.trades[-1]
        if self._undo is not None:
            self._undo.append(lambda: self.trades.remove(row))
        return len(self.trades)

    def _mon_totals(self, args):
        u = self.users[args[1]]
        self._change(u, current_cycle_profit=u.get('current_cycle_profit', 0) + args[0],
                     current_cycle_trades=u.get('current_cycle_trades', 0) + 1)
        return 'UPDATE 1'

    def _billing_start(self, verb, s, args):
        u = self.users.get(args[0])
        if u is not None and u.get('billing_cycle_start') is None:
            self._change(u, billing_cycle_start=args[1])
        return 'UPDATE 1'

    def _mon_pre_row_time(self, args):
        stamps = [d['acknowledged_at'] for d in self.deliveries.values()
                  if d['signal_id'] == args[0] and d['user_id'] == args[1] and d['acknowledged_at']]
        pick = max if 'MAX(' in self._mon_sql else min
        return pick(stamps, default=None)

    def _mon_scan_users(self, args):
        out = []
        for uid, u in self.users.items():
            if any(r['user_id'] == uid and (r['status'] in ('open', 'needs_recovery') or (
                    r['last_fill_at'] and r['last_fill_at'] > self.now() - timedelta(hours=1)))
                   for r in self.positions.values()):
                last = max((f['time'] for f in self.fills if f['user_id'] == uid), default=None)
                out.append(dict(u, last_fill=last))
        return out

    def _position_fills(self, args):
        if self._mon_sql.startswith('SELECT'):
            return next((1 for f in self.fills if f['user_id'] == args[0] and f['fill_id'] == args[1]), None)
        self.fills.append({'user_id': args[0], 'fill_id': args[2], 'time': args[8]})
        return 'INSERT 0 1'


def offer(db, user_id, mtid, offer_ms, ref, stop, r_b, n2):
    """One offer of a leader's trade delivered to one user; returns the delivery. A re-offer reuses the signal."""
    sg = next((s for s in db.signals.values() if s.get('master_trade_id') == mtid), None)
    if sg is None:
        sg = db.add_signal('sig-hold-' + mtid, strategy='hold')
        sg.update(action='BUY', symbol='BNB/USDT', entry_price=ref, stop_loss=stop, take_profit=None,
                  master_trade_id=mtid, hold_r_b=r_b, hold_n2=n2, hold_leader_trade_id='leader-' + mtid,
                  hold_leader_entry_ms=offer_ms)
    offers = getattr(db, 'offers', None)
    if offers is not None:
        row = offers.get((mtid, offer_ms))
        if row is None:
            kind = 'reoffer' if any(k[0] == mtid for k in offers) else 'entry'
            row = offers[(mtid, offer_ms)] = {'master_trade_id': mtid, 'offer_ms': offer_ms, 'offer_kind': kind,
                                              'received_at': db.now(), 'delivered': 0}
        row['delivered'] += 1
    return db.add_delivery(user_id, sg['id'], offer_ms=offer_ms)


def add_bnb(venue, mark, day_volume=500_000_000):
    """BNB on the venue: szDecimals 3, 10x, then 5x from $3M notional."""
    venue.meta['universe'] = [u for u in venue.meta['universe'] if u['name'] != 'BNB'] + [
        {'name': 'BNB', 'szDecimals': 3, 'maxLeverage': 10, 'marginTableId': BNB_MARGIN_TABLE}]
    venue.meta['marginTables'] = [[BNB_MARGIN_TABLE, {'description': 'tiered 10x', 'marginTiers': [
        {'lowerBound': '0.0', 'maxLeverage': 10}, {'lowerBound': '3000000.0', 'maxLeverage': 5}]}]]
    venue.mids['BNB'] = venue.marks['BNB'] = mark
    venue.volumes['BNB'] = day_volume


def fire_stop(venue, wallet, oid, px):
    """The resting reduce-only order `oid` fills at px: it leaves the book, the position shrinks, one fill."""
    orders = venue.acct(wallet)['orders']
    order = next(o for o in orders if o['oid'] == oid)
    coin, is_buy = order['coin'], order['side'] == 'B'
    cur = venue.szi(wallet, coin)
    if not cur or (cur > 0) == is_buy:
        raise AssertionError('fire_stop: nothing to reduce on %s' % coin)
    size = abs(cur) if order['isPositionTpsl'] else min(abs(cur), float(order['origSz']))
    orders.remove(order)
    left = cur + size if is_buy else cur - size
    venue.set_position(wallet, coin, left, venue.acct(wallet)['positions'][coin]['entryPx'])
    venue.add_fill(wallet, coin, order['side'], size, px, 'Close ' + ('Short' if is_buy else 'Long'),
                   venue.now_ms, oid, cur)
    venue._set_status(oid, 'filled')
