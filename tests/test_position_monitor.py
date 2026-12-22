"""
position_monitor (parity spec 1.8 a close needs proof, 1.9 recorded exactly once, 1.10 fill scan in the budget).
"""
import asyncio
import re
import sys
import types
from datetime import datetime, timedelta, timezone

import pytest

from tests.fakes import fake_hl                       # installs the SDK stubs first
from tests.fakes.fake_close import CloseDB
from tests.fakes.fake_hl import creds, fast_sleep, venue  # noqa: F401  (fixtures)
from tests.fakes.fake_pool import FakePool

import hl_orders
import hl_rate
import position_monitor as pm

UID = 7
WALLET = '0x%040x' % UID


def utc_of(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).replace(tzinfo=None)


class MonitorDB(CloseDB):
    """CloseDB plus the monitor's tagged statements, rolled back by FakeConn.transaction()."""

    def __init__(self):
        super().__init__()
        self.fills = []             # position_fills rows
        self.fill_insert_fails = set()

    def run(self, verb, sql, args):
        s = self._mon_sql = ' '.join(sql.split())
        tag = re.match(r'/\* mon:(\w+) \*/', s)
        if tag or 'position_fills' in s.split(' WHERE ')[0]:
            self.log.append((verb, s, args))
            for i, (needle, exc) in enumerate(self.fail_next):
                if needle in s:
                    del self.fail_next[i]
                    raise exc
            if tag:
                return getattr(self, '_mon_' + tag.group(1))(args)
            return self._position_fills(s, args)
        if 'FROM open_positions op JOIN follower_users u' in s and s.startswith('SELECT op.id'):
            return [dict(r, user_api_key=self.users[r['user_id']]['api_key']) for r in self.positions.values()
                    if r['status'] == 'open']
        return super().run(verb, sql, args)

    def _undoable(self, fn):
        if self._undo is not None:
            self._undo.append(fn)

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
        self._undoable(lambda: self.trades.remove(row))
        return len(self.trades)

    def _mon_totals(self, args):
        u = self.users[args[1]]
        self._change(u, current_cycle_profit=u.get('current_cycle_profit', 0) + args[0],
                     current_cycle_trades=u.get('current_cycle_trades', 0) + 1)
        return 'UPDATE 1'

    def _billing_start(self, verb, s, args):
        u = self.users[args[0]]
        if u.get('billing_cycle_start') is None:
            self._change(u, billing_cycle_start=args[1])
        return 'UPDATE 1'

    def _mon_pre_row_time(self, args):
        pick = max if 'MAX(' in self._mon_sql else min
        return pick((d['acknowledged_at'] for d in self.deliveries.values()
                    if d['signal_id'] == args[0] and d['user_id'] == args[1] and d['acknowledged_at']), default=None)

    def _mon_scan_users(self, args):
        out = []
        for uid, u in self.users.items():
            if any(r['user_id'] == uid and (r['status'] in ('open', 'needs_recovery') or (
                    r['last_fill_at'] and r['last_fill_at'] > self.now() - timedelta(hours=1)))
                   for r in self.positions.values()):
                last = max((f['time'] for f in self.fills if f['user_id'] == uid), default=None)
                out.append(dict(u, last_fill=last))
        return out

    def _position_fills(self, s, args):
        if s.startswith('SELECT'):
            return next((1 for f in self.fills if f['user_id'] == args[0] and f['fill_id'] == args[1]), None)
        if args[2] in self.fill_insert_fails:
            raise RuntimeError('insert failed')
        self.fills.append({'user_id': args[0], 'fill_id': args[2], 'time': args[8]})
        return 'INSERT 0 1'


@pytest.fixture
def notes(monkeypatch):
    sent = []

    async def _notify(title, details, level='warning'):
        sent.append((title, level, details))
        return True
    monkeypatch.setattr(pm, 'notify_admin', _notify)
    return sent


@pytest.fixture
def db(venue):
    d = MonitorDB()
    d.clock = utc_of(venue.now_ms)
    return d


@pytest.fixture
def make(venue, db, creds, notes, fast_sleep, monkeypatch):
    """make() -> a new PositionMonitor (a restart) on the same database and venue."""
    import os
    from cryptography.fernet import Fernet
    monkeypatch.setattr(pm, 'cipher', Fernet(os.environ['CREDENTIALS_ENCRYPTION_KEY'].encode()))
    db.add_user(UID, encrypt=creds)
    clock = {'t': 1000.0}

    def _make(pool=None):
        m = pm.PositionMonitor(pool or FakePool(db))
        m._clock = lambda: clock['t']
        return m
    _make.clock = clock
    return _make


def position(db, venue, **kw):
    """An open ADA long of 100 with its SL and TP resting; the venue position is already gone."""
    sl = venue.add_order(WALLET, 'ADA', 'A', 100, 0.45, 'Stop Market')
    tp = venue.add_order(WALLET, 'ADA', 'A', 100, 0.55, 'Take Profit Limit')
    fields = dict(user_id=UID, signal_id=1, entry_order_id='500', sl_order_id=str(sl), tp_order_id=str(tp),
                  quantity=100.0, entry_fill_price=0.5, status='open', exit_hint=None, close_fill_qty=None)
    fields.update(kw)
    return db.add_position(**fields)


def fill(venue, side, sz, px, ms=0, oid=900, pnl=0.0, start=100.0, coin='ADA'):
    venue.add_fill(WALLET, coin, side, sz, px, 'x', venue.now_ms + ms, oid, start)
    venue.acct(WALLET)['fills'][-1]['closedPnl'] = str(pnl)


def entry_fill(venue, ms=-600_000, oid=500):
    fill(venue, 'B', 100.0, 0.5, ms, oid, start=0.0)


def exit_fill(venue, px=0.45, ms=-60_000, pnl=-5.0, **kw):
    fill(venue, 'A', kw.pop('sz', 100.0), px, ms, pnl=pnl, **kw)


async def check(monitor, db, row):
    u = db.users[row['user_id']]
    await monitor.check_position(dict(db.positions[row['id']], user_api_key=u['api_key'],
                                      hl_private_key_encrypted=u['hl_private_key_encrypted'],
                                      hl_wallet_address=u['hl_wallet_address']))


def oids(venue):
    return sorted(str(o['oid']) for o in venue.orders(WALLET))


def profit(db):
    return db.users[UID].get('current_cycle_profit', 0)


# ================================================================ 1.8 a close needs proof
@pytest.mark.parametrize('reply', [None, {}, {'error': 'Could not parse JSON'}, {'marginSummary': {}}])
async def test_an_unreadable_position_reply_changes_nothing(make, db, venue, reply):
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue)
    venue.script('user_state', lambda address: reply)
    venue.external_cancel(WALLET, int(row['tp_order_id']))     # one leg gone: it must still not read as closed
    before = oids(venue)
    m = make()
    await check(m, db, row)
    make.clock['t'] += 700
    await check(m, db, row)
    assert db.positions[row['id']]['status'] == 'open' and db.trades == [] and oids(venue) == before


async def test_ada_closed_while_bnb_is_open_is_recorded(make, db, venue):
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue)
    venue.set_position(WALLET, 'BNB', 2.0, 600.0)
    await check(make(), db, row)
    [t] = db.trades
    assert (t['exit_price'], t['profit_usd'], t['exit_type'], t['position_size']) == (0.45, -5.0, 'SL', 100.0)
    assert db.positions[row['id']]['status'] == 'closed' and profit(db) == -5.0 and oids(venue) == []


async def test_only_an_entry_fill_records_nothing_and_the_sl_still_rests(make, db, venue):
    row = position(db, venue)
    venue.external_cancel(WALLET, int(row['tp_order_id']))
    fill(venue, 'B', 100.0, 0.51, -600_000, 500, start=0.0)     # filled away from the row's recorded price
    before = oids(venue)
    await check(make(), db, row)
    assert db.positions[row['id']]['status'] == 'open' and db.trades == [] and oids(venue) == before


async def test_flat_once_then_live_stays_open(make, db, venue):
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue)
    live = {'assetPositions': [{'position': {'coin': 'ADA', 'szi': '100.0'}}]}
    seen = []
    venue.script('user_state', lambda a: live if seen else seen.append(1) or {'assetPositions': []})
    await check(make(), db, row)
    assert db.positions[row['id']]['status'] == 'open' and db.trades == []


@pytest.mark.parametrize('path', ['entry_oid', 'entry_cloid', 'pre_row_time'])
async def test_an_sl_that_filled_before_promotion_is_still_our_exit(make, db, venue, path):
    """opened_at is stamped after the legs are placed (SQL_PROMOTE), so it is later than such an SL fill."""
    kw = {'opened_at': utc_of(venue.now_ms)}
    if path != 'entry_oid':
        kw.update(entry_order_id='unknown', entry_cloids=True)
    row = position(db, venue, **kw)
    if path == 'entry_oid':
        entry_fill(venue, ms=-90_000)
    elif path == 'entry_cloid':
        cloid = hl_orders.make_cloid(hl_orders.Leg.ENTRY, row['id'], 2)
        venue._record(777, WALLET, 'ADA', True, 100.0, 0.0, 0.5, 'filled', cloid)
        entry_fill(venue, ms=-90_000, oid=777)
    else:
        sig = db.add_signal('s')
        db.add_delivery(UID, sig['id'], acknowledged_at=utc_of(venue.now_ms - 100_000))
        row['signal_id'] = sig['id']
    exit_fill(venue, ms=-80_000)
    await check(make(), db, row)
    assert [t['exit_price'] for t in db.trades] == [0.45]


async def test_an_earlier_exit_of_the_same_coin_is_not_ours(make, db, venue):
    row = position(db, venue)
    exit_fill(venue, px=0.7, ms=-700_000, pnl=20.0)     # the previous trade
    entry_fill(venue)
    exit_fill(venue)
    await check(make(), db, row)
    assert [(t['exit_price'], t['profit_usd']) for t in db.trades] == [(0.45, -5.0)]


async def test_extra_customer_units_and_later_fills_are_not_billed(make, db, venue):
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue, sz=60.0, px=0.45, ms=-60_000, pnl=-3.0, start=160.0)
    exit_fill(venue, sz=100.0, px=0.55, ms=-50_000, pnl=5.0, start=100.0, oid=901)    # only 40 are ours
    exit_fill(venue, sz=100.0, px=0.9, ms=-40_000, pnl=40.0, start=100.0, oid=902)    # the customer's own later sale
    fill(venue, 'A', 100.0, 0.9, -30_000, 903, pnl=0.0, start=0.0)                    # opens a short: closes nothing
    await check(make(), db, row)
    [t] = db.trades
    assert t['profit_usd'] == -1.0 and t['exit_price'] == pytest.approx(0.49) and t['position_size'] == 100.0


async def test_unreadable_fills_leave_the_row_open_then_record_once(make, db, venue):
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue)
    venue.script('user_fills_by_time', lambda *a: {'error': 'x'}, times=3)
    before = oids(venue)
    m = make()
    for _ in range(3):
        await check(m, db, row)
        make.clock['t'] += 900                           # a read error never becomes needs_review
        assert db.positions[row['id']]['status'] == 'open' and oids(venue) == before
    await check(m, db, row)
    await check(m, db, row)
    assert len(db.trades) == 1 and oids(venue) == [] and len(db.errors('MONITOR_FILLS_UNREADABLE')) >= 1


async def test_no_exit_fill_for_ten_minutes_is_needs_review_and_a_restart_only_delays_it(make, db, venue):
    row = position(db, venue)
    entry_fill(venue)
    m = make()
    await check(m, db, row)
    make.clock['t'] += 599
    await check(m, db, row)
    assert db.positions[row['id']]['status'] == 'open'
    make.clock['t'] += 100
    m = make()                                           # restart: its clock starts again
    await check(m, db, row)
    assert db.positions[row['id']]['status'] == 'open' and len(oids(venue)) == 2
    make.clock['t'] += 600
    await check(m, db, row)
    assert db.positions[row['id']]['status'] == 'needs_review' and db.trades == [] and oids(venue) == []
    assert len(db.errors('MONITOR_NEEDS_REVIEW')) == 1


async def test_a_partial_exit_waits_for_the_rest_and_is_recorded_from_it_after_ten_minutes(make, db, venue):
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue, sz=40.0, pnl=-2.0)
    m = make()
    await check(m, db, row)
    assert db.trades == [] and db.positions[row['id']]['status'] == 'open'
    make.clock['t'] += 600
    await check(m, db, row)
    assert [(t['position_size'], t['profit_usd']) for t in db.trades] == [(40.0, -2.0)]
    assert len(db.errors('MONITOR_PARTIAL_EXIT')) == 1


@pytest.mark.parametrize('case', ['read_fails', 'job_pending', 'in_flight'])
async def test_a_failed_read_or_a_running_close_defers(make, db, venue, case):
    row = position(db, venue, exit_hint='TIME')
    entry_fill(venue)
    exit_fill(venue)
    tok = None
    if case == 'read_fails':
        db.fail_next.append(('t1c:exit_hint', RuntimeError('db')))
    elif case == 'in_flight':
        tok = pm.follower_guard.mark(UID)
    else:
        base = db._t1c_exit_hint
        db._t1c_exit_hint = lambda *a: [dict(base(*a)[0], job_busy=1)]
    try:
        await check(make(), db, row)
    finally:
        if tok:
            pm.follower_guard.clear(UID, tok)
    assert db.trades == [] and db.positions[row['id']]['status'] == 'open' and len(oids(venue)) == 2


async def test_a_leg_that_cannot_be_cancelled_raises_an_alarm(make, db, venue):
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue)
    venue.script('cancel', lambda *a: {'status': 'err', 'response': 'no'})
    await check(make(), db, row)
    [alarm] = db.errors('MONITOR_LEG_LEFT')                                       # one alarm, naming both
    assert alarm['context']['oids'] == sorted([row['sl_order_id'], row['tp_order_id']])
    assert db.trades == []                                                        # our legs still rest: wait


# ================================================================ 1.9 exactly once
async def test_entry_equals_exit_is_recorded(make, db, venue):
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue, px=0.5, pnl=0.0)
    await check(make(), db, row)
    assert len(db.trades) == 1 and db.positions[row['id']]['status'] == 'closed'


@pytest.mark.parametrize('missing', ['entry_fill_price', 'quantity'])
async def test_missing_entry_price_or_size_is_needs_review(make, db, venue, missing):
    row = position(db, venue, **{missing: None})
    await check(make(), db, row)
    assert db.positions[row['id']]['status'] == 'needs_review' and db.trades == [] and oids(venue) == []


class Kill(BaseException):
    pass


async def test_a_kill_before_or_after_any_statement_records_one_trade_and_one_profit(make, db, venue):
    total = 0
    n = 0
    while True:
        n += 1
        db.positions.clear()
        db.trades.clear()
        db.users[UID].update(current_cycle_profit=0, current_cycle_trades=0, billing_cycle_start=None)
        venue.acct(WALLET).update(orders=[], fills=[])
        row = position(db, venue)
        entry_fill(venue)
        exit_fill(venue)
        count = [0]

        def hook(when, kind, sql):
            count[0] += 1
            if count[0] == n:
                raise Kill()
        db.hook = hook
        try:
            await check(make(), db, row)
            killed = False
        except Kill:
            killed = True
        db.hook = None
        if not killed:
            break
        total += 1
        await check(make(), db, row)                     # the restarted process
        await check(make(), db, row)
        assert (len(db.trades), profit(db), db.users[UID]['current_cycle_trades']) == (1, -5.0, 1), n
        assert db.positions[row['id']]['status'] == 'closed' and db.users[UID]['billing_cycle_start']
    assert total >= 10                                   # BEGIN, four statements, COMMIT and the reads around them


async def test_two_monitors_on_one_row_record_one_trade(make, db, venue):
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue)
    a, b = make(FakePool(db, yields=True)), make(FakePool(db, yields=True))
    await asyncio.gather(check(a, db, row), check(b, db, row))
    assert (len(db.trades), profit(db)) == (1, -5.0)


async def test_an_existing_trade_for_the_row_is_never_added_again(make, db, venue):
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue)
    db.trades.append({'trade_id': 'trade_pos_%d' % row['id']})
    await check(make(), db, row)
    assert len(db.trades) == 1 and profit(db) == 0 and db.positions[row['id']]['status'] == 'closed'


async def test_a_failed_transaction_leaves_the_row_open_and_retries(make, db, venue):
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue)
    db.fail_next.append(('mon:totals', RuntimeError('deadlock')))
    m = make()
    await check(m, db, row)
    assert db.trades == [] and db.positions[row['id']]['status'] == 'open'
    assert len(db.errors('TRADE_CLOSE_RECORD_ERROR')) == 1
    await check(m, db, row)
    assert (len(db.trades), profit(db)) == (1, -5.0)


async def test_the_reconciliation_backfill_cannot_add_a_trade(monkeypatch):
    """It names columns `trades` does not have and omits the NOT NULL trade_id, so Postgres refuses every insert."""
    monkeypatch.setitem(sys.modules, 'asyncpg', sys.modules.get('asyncpg') or types.ModuleType('asyncpg'))
    import follower_models as fm
    import trade_reconciliation as tr
    seen = []

    class Conn:
        async def fetchval(self, sql, *args):
            return 0

        async def execute(self, sql, *args):
            seen.append(sql)
    now = 1_790_000_000_000
    await tr.backfill_trades(Conn(), UID, [{'symbol': 'ADA', 'side': 'long', 'entry_price': 0.5, 'exit_price': 0.55,
                                            'quantity': 100, 'pnl_usd': 5.0, 'pnl_pct': 10.0, 'entry_time': now,
                                            'exit_time': now + 1000, 'fee': 0}])
    named = {c.strip() for c in re.search(r'INSERT INTO trades \((.*?)\)', ' '.join(seen[0].split())).group(1).split(',')}
    columns = fm.Trade.__table__.columns
    assert named - set(columns.keys()) and 'trade_id' not in named and not columns['trade_id'].nullable
    assert not any('follower_users' in sql for sql in seen)


# ================================================================ clients, start-up, outages
async def test_a_renewed_key_is_used_on_the_next_call(make, db, venue, creds):
    m = make()
    u = db.users[UID]
    first = await m.get_exchange(u['api_key'], u['hl_private_key_encrypted'], WALLET)
    assert await m.get_exchange(u['api_key'], u['hl_private_key_encrypted'], WALLET) is first
    second = await m.get_exchange(u['api_key'], creds('0x' + '9' * 64), WALLET)
    assert second[1].wallet.key == '0x' + '9' * 64


async def test_a_bad_key_is_a_credential_error_and_leaves_the_row(make, db, venue):
    row = position(db, venue)
    db.users[UID]['hl_private_key_encrypted'] = 'garbage'
    m = make()
    with pytest.raises(pm.CredentialError):
        await m.get_exchange('k', 'garbage', WALLET)
    await check(m, db, row)
    await check(m, db, row)
    assert db.positions[row['id']]['status'] == 'open' and len(db.errors('MONITOR_READ_FAILED')) == 1


async def test_start_up_retries_until_hyperliquid_answers(make, venue, fast_sleep, notes):
    venue.script('spot_meta', lambda: ConnectionError('down'), times=3)
    m = make()
    await m.wait_for_venue()
    assert m.info is not None and fast_sleep == [10, 20, 40] and len(notes) == 1


async def test_a_long_database_outage_mails_once(make, notes, monkeypatch):
    m = make()

    async def down():
        make.clock['t'] += 60
        if make.clock['t'] > 1000 + 1800:
            raise asyncio.CancelledError
        raise ConnectionError('db down')
    monkeypatch.setattr(m, 'check_all_positions', down)
    await m.run()
    assert [t for t, _, _ in notes] == ['POSITION_MONITOR_DOWN (HL)']


# ================================================================ 1.10 the fill scan
async def test_users_without_rows_cost_no_scan_weight(make, db, venue, creds):
    for uid in range(100, 200):
        db.add_user(uid, encrypt=creds)
    await make().check_all_positions()
    assert venue.weight == 0 and hl_rate.window()[0] == 0


async def test_no_fill_is_lost_across_scans_or_a_restart(make, db, venue):
    db.clock = None
    position(db, venue, status='closed', last_fill_at=datetime.now(timezone.utc).replace(tzinfo=None))
    venue.now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    for i, ms in enumerate((-300_000, -200_000, -100_000)):
        fill(venue, 'A', 1.0, 0.5, ms, oid=i)
    tids = [str(f['tid']) for f in venue.acct(WALLET)['fills']]
    db.fill_insert_fails = {tids[1]}
    m = make()
    await m.check_all_positions()
    assert [f['fill_id'] for f in db.fills] == tids[:1]
    db.fill_insert_fails = set()
    await m.check_all_positions()                        # inside the 5 minutes: no scan
    assert len(db.fills) == 1
    await make().check_all_positions()                   # a restart
    assert [f['fill_id'] for f in db.fills] == tids


async def test_a_row_without_the_cloid_marker_is_never_looked_up_by_entry_cloid(make, db, venue):
    """A row of a build without cloids: we have no ids to derive; its exit is anchored on the pre-row time."""
    row = position(db, venue, entry_order_id='unknown')
    sig = db.add_signal('s')
    db.add_delivery(UID, sig['id'], acknowledged_at=utc_of(venue.now_ms - 100_000))
    row['signal_id'] = sig['id']
    exit_fill(venue, ms=-80_000)
    await check(make(), db, row)
    assert [t['exit_price'] for t in db.trades] == [0.45] and 'query_order_by_cloid' not in venue.names()


# ================================================================ wave 1 review fixes
async def test_profit_is_measured_from_our_entry_fills_not_the_rows_price_or_hls_closed_pnl(make, db, venue):
    """M5: the pre-row holds the signal price, and closedPnl is against an average with the customer's units."""
    row = position(db, venue, entry_fill_price=0.6)
    entry_fill(venue)
    exit_fill(venue, pnl=-99.0)
    await check(make(), db, row)
    [t] = db.trades
    assert (t['entry_price'], t['profit_usd']) == (0.5, -5.0) and profit(db) == -5.0


async def test_a_flat_row_takes_our_own_exit_over_an_earlier_hand_sale(make, db, venue):
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue, px=0.9, ms=-90_000, start=200.0, oid=901)                  # theirs, sold by hand first
    exit_fill(venue, ms=-60_000, start=100.0, oid=int(row['sl_order_id']))      # our stop
    await check(make(), db, row)
    [t] = db.trades
    assert (t['exit_price'], t['profit_usd']) == (0.45, -5.0)


@pytest.mark.parametrize('new_position', [150.0, -50.0])
async def test_a_position_that_went_through_zero_is_no_longer_ours(new_position, make, db, venue):
    """M12: they closed everything by hand and opened again: the row must not stay open on the new position."""
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue, ms=-90_000, oid=901)
    venue.set_position(WALLET, 'ADA', new_position, 0.4)
    await check(make(), db, row)
    [t] = db.trades
    assert (t['position_size'], t['exit_price'], db.positions[row['id']]['status']) == (100.0, 0.45, 'closed')
    assert venue.szi(WALLET, 'ADA') == new_position and venue.order_calls() == []


def fill_starts(venue):
    return [a[1] for _, n, a in venue.calls if n == 'user_fills_by_time']


async def test_fills_are_read_from_a_day_before_the_entry(make, db, venue):
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue)
    await check(make(), db, row)
    assert min(fill_starts(venue)) == venue.now_ms - 86_400_000


async def test_unreadable_fills_are_read_less_and_less_often(make, db, venue):
    row = position(db, venue)
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))
    m = make()
    read_at = []
    for t in range(0, 2400, 30):
        make.clock['t'] = 1000.0 + t
        before = len(fill_starts(venue))
        await check(m, db, row)
        if len(fill_starts(venue)) > before:
            read_at.append(t)
    assert read_at == [0, 60, 180, 420, 900, 1500, 2100]


async def test_resting_orders_naming_the_ended_row_are_cancelled_and_others_left(make, db, venue):
    """M7: a replaced or unrecorded leg of the row would block later entries."""
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue)

    def resting(cloid, listed=True):
        oid = venue.add_order(WALLET, 'ADA', 'A', 100, 0.45, 'Stop Market')
        venue.acct(WALLET)['orders'][-1]['cloid'] = cloid if listed else None
        venue._record(oid, WALLET, 'ADA', False, 100, 100, 0.45, 'open', cloid)
        return str(oid)
    mine = [resting(hl_orders.make_cloid(hl_orders.Leg.SL, row['id'], 7)),
            resting(hl_orders.make_cloid(hl_orders.Leg.TP, row['id'], 8), listed=False)]
    theirs = [resting(None), resting(hl_orders.make_cloid(hl_orders.Leg.SL, row['id'] + 1, 7))]
    await check(make(), db, row)
    assert len(db.trades) == 1 and oids(venue) == sorted(theirs) and not set(mine) & set(oids(venue))


async def test_position_reads_log_at_once_and_mail_once_after_three_ticks(make, db, venue, notes):
    """P4."""
    rows_ = [position(db, venue), position(db, venue)]
    venue.script('user_state', lambda *a: ConnectionError('down'))
    m = make()
    for tick_ in (1, 2, 3, 4):
        for row in rows_:
            await check(m, db, row)
        assert len(db.errors('MONITOR_READ_FAILED')) == 2
        assert [n for n, _, _ in notes].count('MONITOR_READ_FAILED (HL)') == (1 if tick_ >= 3 else 0), tick_


async def test_the_monitors_clients_carry_a_request_timeout(make, db, venue, monkeypatch):
    """P5."""
    seen = []

    class SpyInfo(pm.Info):
        def __init__(self, *a, **kw):
            seen.append(('Info', kw.get('timeout')))
            super().__init__(*a, **kw)

    class SpyExchange(pm.Exchange):
        def __init__(self, *a, **kw):
            seen.append(('Exchange', kw.get('timeout')))
            super().__init__(*a, **kw)
    monkeypatch.setattr(pm, 'Info', SpyInfo)
    monkeypatch.setattr(pm, 'Exchange', SpyExchange)
    u = db.users[UID]
    await make().get_exchange(u['api_key'], u['hl_private_key_encrypted'], WALLET)
    assert seen == [('Info', 10.0), ('Exchange', 10.0)]


async def test_an_exit_order_hl_does_not_know_is_unread_for_ten_minutes_then_not_ours(make, db, venue, monkeypatch):
    """S3: orderStatus 'unknownOid' for the oid of a fill is lag, not an answer."""
    clock = {'t': 0.0}
    monkeypatch.setattr(pm, '_clock', lambda: clock['t'])
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue)
    venue.oid_orders.pop(900)
    m = make()
    await check(m, db, row)
    assert db.trades == [] and db.positions[row['id']]['status'] == 'open'
    clock['t'] += 600
    make.clock['t'] += 600
    await check(m, db, row)
    assert [t['exit_price'] for t in db.trades] == [0.45] and db.errors('MONITOR_EXIT_UNIDENTIFIED')


# ================================================================ lead's review of the monitor half
def resting_order(venue, cloid, listed=True, known=True):
    oid = venue.add_order(WALLET, 'ADA', 'A', 100, 0.45, 'Stop Market')
    venue.acct(WALLET)['orders'][-1]['cloid'] = cloid if listed else None
    if known:
        venue._record(oid, WALLET, 'ADA', False, 100, 100, 0.45, 'open', cloid)
    return str(oid)


@pytest.mark.parametrize('case', ['status_fails', 'unknown_oid'])
async def test_an_unread_resting_order_holds_the_flat_row_ten_minutes_and_is_never_silent(case, make, db, venue):
    """It may be a leg of this row: alarm, wait for it, but not for ever."""
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue)
    oid = resting_order(venue, None, listed=False, known=case == 'status_fails')
    if case == 'status_fails':
        venue.script('query_order_by_oid', lambda address, o: ConnectionError('down') if o == int(oid)
                     else NotImplemented)
    m = make()
    await check(m, db, row)
    assert db.trades == [] and db.positions[row['id']]['status'] == 'open' and db.errors('MONITOR_LEG_LEFT')
    make.clock['t'] += 600
    await check(m, db, row)
    assert len(db.trades) == 1 and db.positions[row['id']]['status'] == 'closed' and oid in oids(venue)


@pytest.mark.parametrize('entry', ['no_entry_fill', 'entry_unreadable'])
async def test_a_zero_crossing_counts_only_after_a_real_fill_of_our_entry(entry, make, db, venue):
    """With the pre-row time as the anchor, the customer closing an earlier position of theirs looks like our exit."""
    kw = {} if entry == 'no_entry_fill' else {'entry_order_id': 'unknown', 'entry_cloids': True}
    row = position(db, venue, **kw)
    sig = db.add_signal('s')
    db.add_delivery(UID, sig['id'], acknowledged_at=utc_of(venue.now_ms - 100_000))
    row['signal_id'] = sig['id']
    exit_fill(venue, ms=-90_000, oid=901)                                   # theirs, down to zero
    if entry == 'entry_unreadable':
        venue.script('query_order_by_cloid', lambda *a: ConnectionError('down'))
    venue.set_position(WALLET, 'ADA', 150.0, 0.5)                           # ours and theirs, live
    before = oids(venue)
    m = make()
    await check(m, db, row)
    make.clock['t'] += 900
    await check(m, db, row)
    assert db.trades == [] and db.positions[row['id']]['status'] == 'open' and oids(venue) == before


@pytest.mark.parametrize('live', [150.0, 0.0])
async def test_nothing_after_the_first_zero_crossing_is_ours(live, make, db, venue):
    """They closed it by hand; a stop of ours that filled afterwards sold units they bought since."""
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue, ms=-90_000, oid=901)                                   # our share: gone at 0.45
    exit_fill(venue, px=0.3, ms=-30_000, oid=int(row['sl_order_id']))
    venue.set_position(WALLET, 'ADA', live, 0.4)
    await check(make(), db, row)
    [t] = db.trades
    assert (t['exit_price'], t['profit_usd']) == (0.45, -5.0)


def our_share_sold(db, venue):
    """Our stop filled; the coin is not flat: the other 150 are the customer's."""
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue, oid=int(row['sl_order_id']), start=250.0)
    venue.external_cancel(WALLET, int(row['sl_order_id']))
    venue.set_position(WALLET, 'ADA', 150.0, 0.45)
    return row


async def hours(monitor, make, db, row, seconds=7200):
    for _ in range(seconds // 60):
        await check(monitor, db, row)
        make.clock['t'] += 60


@pytest.mark.parametrize('stuck', ['cancel_fails', 'unread'])
async def test_while_they_still_hold_the_coin_no_time_limit_releases_a_resting_order(stuck, make, db, venue):
    """A leg of ours left resting would sell their units: the row stays open until it is proven gone."""
    row = our_share_sold(db, venue)
    if stuck == 'cancel_fails':
        oid = resting_order(venue, hl_orders.make_cloid(hl_orders.Leg.SL, row['id'], 7))
        venue.script('cancel', lambda account, coin, o: ConnectionError('down') if o == int(oid) else NotImplemented)
    else:
        oid = resting_order(venue, None, listed=False)
        venue.script('query_order_by_oid', lambda address, o: ConnectionError('down') if o == int(oid)
                     else NotImplemented)
    m = make()
    await hours(m, make, db, row)
    assert db.trades == [] and db.positions[row['id']]['status'] == 'open' and db.errors('MONITOR_LEG_LEFT')
    asked = sum(1 for _, n, a in venue.calls if n == 'frontend_open_orders')
    assert asked < 20, asked                                  # retried with a back-off, not every tick
    venue._scripts.clear()
    make.clock['t'] += 600
    await check(m, db, row)
    assert len(db.trades) == 1 and db.positions[row['id']]['status'] == 'closed'


def cancels_refused(venue):
    """A revoked API wallet: every cancel is refused, reads still work."""
    venue.script('cancel', lambda *a: {'status': 'err', 'response': 'User or API Wallet 0xabc does not exist.'})


async def test_a_revoked_key_on_a_flat_coin_is_still_billed_once_after_the_wait(make, db, venue):
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue)
    cancels_refused(venue)
    m = make()
    await check(m, db, row)
    assert db.trades == [] and db.positions[row['id']]['status'] == 'open' and db.errors('MONITOR_LEG_LEFT')
    await hours(m, make, db, row, 1800)
    assert len(db.trades) == 1 and db.positions[row['id']]['status'] == 'closed' and profit(db) == -5.0
    named = ' '.join(str(e['context']) for e in db.errors('MONITOR_LEG_LEFT'))
    assert row['sl_order_id'] in named and row['tp_order_id'] in named


async def test_a_leg_hyperliquid_dropped_by_itself_is_recorded_without_waiting(make, db, venue):
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue)
    venue.acct(WALLET)['orders'] = []              # HL drops reduce-only triggers once flat
    cancels_refused(venue)
    await check(make(), db, row)
    assert len(db.trades) == 1 and db.errors('MONITOR_LEG_LEFT') == []


@pytest.mark.parametrize('reply', [{}, None, 'busy', [{}], [None], [{'coin': 'ADA', 'reduceOnly': True}]])
async def test_an_unrecognised_open_orders_reply_never_proves_a_leg_gone(reply, make, db, venue):
    row = our_share_sold(db, venue)
    cancels_refused(venue)
    venue.script('frontend_open_orders', lambda *a: reply)
    await check(make(), db, row)
    assert db.trades == [] and db.positions[row['id']]['status'] == 'open'
    assert db.errors('MONITOR_LEG_LEFT') != []


async def test_the_wait_is_timed_over_the_flat_phase_only(make, db, venue):
    row = position(db, venue)
    entry_fill(venue)
    exit_fill(venue)
    cancels_refused(venue)
    m = make()
    await check(m, db, row)
    make.clock['t'] += 3000
    venue.set_position(WALLET, 'ADA', 100.0, 0.5)          # live again
    await check(m, db, row)
    venue.set_position(WALLET, 'ADA', 0.0)
    await check(m, db, row)
    assert db.trades == [] and db.positions[row['id']]['status'] == 'open'


@pytest.mark.parametrize('failing', ['listing', 'order_status'])
async def test_a_leg_known_to_be_ours_stays_known_after_a_failed_read(failing, make, db, venue):
    """The customer still holds the coin: nothing releases the row, and no failed read makes the leg look gone."""
    row = our_share_sold(db, venue)
    oid = resting_order(venue, hl_orders.make_cloid(hl_orders.Leg.SL, row['id'], 7), listed=False)
    venue.script('cancel', lambda account, coin, o: ConnectionError('down') if o == int(oid) else NotImplemented)
    m = make()
    await check(m, db, row)
    m._owners.clear()
    venue.script('frontend_open_orders' if failing == 'listing' else 'query_order_by_oid',
                 lambda *a: ConnectionError('down'))
    before = len(venue.names('exchange'))
    await hours(m, make, db, row)
    assert db.trades == [] and db.positions[row['id']]['status'] == 'open'
    assert len(venue.names('exchange')) > before                       # still being cancelled
    assert oid in str(db.errors('MONITOR_LEG_LEFT')[-1]['context'])
