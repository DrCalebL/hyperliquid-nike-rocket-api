"""
In-memory stand-in for the asyncpg pool (Wave 1 HL follower tests and tools/chaos_follower.py).

FakePool(db).acquire() yields a FakeConn whose execute / fetch / fetchrow / fetchval route the exact SQL used by
hosted_trading_loop.py and position_guardian.py (guardian statements carry a '/* hlg:<name> */' tag) to small
handlers over in-memory tables. Unknown SQL raises AssertionError so a drifted statement fails loudly.
The entry path's statements carry '/* hle:<name> */' tags; FakeConn.transaction() undoes its ack_touch / ack_release /
pre_row writes on any BaseException and holds hle:lock's per-user lock until it exits. FakeDB.hook(when, 'db', sql),
when set, is called before and after every statement and BEGIN / COMMIT (kill tests). FakePool(db, yields=True)
suspends once (a bare yield) on acquire() and on every statement.
'NOW()' is FakeDB.now(): naive UTC like Postgres timestamp columns; tests may pin FakeDB.clock.
"""
import asyncio
import json
import re
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

ACTIVE = ('open', 'needs_recovery')
TAG = r'/\* (hlg|hle):(\w+) \*/'


def _utcnow():
    return datetime.now(timezone.utc).replace(tzinfo=None)


class FakeDB:
    def __init__(self):
        self.users = {}
        self.positions = {}
        self.signals = {}
        self.deliveries = {}
        self.trades = []
        self.error_logs = []
        self.log = []                  # (verb, normalised sql, args)
        self.clock = None              # naive UTC datetime pinned by a test, else the real clock
        self.fail_next = []            # [(substring, exception)]: the next matching statement raises
        self._ids = {'positions': 0, 'signals': 0, 'deliveries': 0}
        self.hook = None               # fn(when, 'db', sql): kill tests
        self.entry_locks = {}          # user_id -> asyncio.Lock (hle:lock)
        self._undo = None              # the running statement's transaction undo list

    # ---------- test helpers ----------
    def now(self):
        return self.clock or _utcnow()

    def add_user(self, uid, encrypt=None, **kw):
        """encrypt: the `creds` fixture's function; the stored key then decrypts to '0x' + 64 hex chars."""
        enc = encrypt('0x%064x' % uid) if encrypt else 'enc-%d' % uid
        u = {'id': uid, 'api_key': 'nk_test_user_%04d_abcdefgh' % uid, 'email': 'u%d@example.com' % uid,
             'hl_private_key_encrypted': enc, 'hl_wallet_address': '0x%040x' % uid,
             'agent_active': True, 'credentials_set': True, 'access_granted': True,
             'api_wallet_expires_at': None, 'billing_cycle_start': None}
        u.update(kw)
        self.users[uid] = u
        return u

    def add_position(self, **kw):
        self._ids['positions'] += 1
        row = {'id': self._ids['positions'], 'user_id': 1, 'signal_id': None, 'entry_order_id': 'E1',
               'tp_order_id': None, 'sl_order_id': None, 'symbol': 'ADA/USDT', 'hl_coin': 'ADA', 'side': 'BUY',
               'quantity': 100.0, 'leverage': 5.0, 'entry_fill_price': 0.5, 'target_tp': 0.55,
               'target_sl': 0.45, 'opened_at': self.now(), 'first_fill_at': None, 'last_fill_at': None,
               'status': 'open', 'entry_cloids': None}
        row.update(kw)
        self.positions[row['id']] = row
        return row

    def add_signal(self, signal_id='sig-1', created_at=None):
        self._ids['signals'] += 1
        s = {'id': self._ids['signals'], 'signal_id': signal_id, 'created_at': created_at or self.now()}
        self.signals[s['id']] = s
        return s

    def add_delivery(self, user_id, signal_pk, acknowledged_at=None):
        self._ids['deliveries'] += 1
        d = {'id': self._ids['deliveries'], 'user_id': user_id, 'signal_id': signal_pk,
             'acknowledged': acknowledged_at is not None, 'acknowledged_at': acknowledged_at}
        self.deliveries[d['id']] = d
        return d

    def errors(self, error_type=None):
        return [e for e in self.error_logs if error_type is None or e['error_type'] == error_type]

    def writes(self):
        """INSERT/UPDATE statements on open_positions, in order."""
        return [(v, s, a) for v, s, a in self.log
                if re.sub('^' + TAG + ' ', '', s).startswith(('INSERT INTO open_positions', 'UPDATE open_positions'))]

    # ---------- routing ----------
    def run(self, verb, sql, args):
        s = ' '.join(sql.split())
        self.log.append((verb, s, args))
        for i, (needle, exc) in enumerate(self.fail_next):
            if needle in s:
                del self.fail_next[i]
                raise exc
        tag = re.match(TAG, s)
        if tag:
            return getattr(self, '_%s_%s' % tag.groups())(verb, s, args)
        for needle, handler in (
                ('INSERT INTO error_logs', self._error_log),
                ('UPDATE signal_deliveries SET acknowledged = true', self._ack),
                ('SELECT id FROM signals WHERE signal_id = $1', self._signal_pk),
                ('SELECT COUNT(*) FROM open_positions WHERE user_id = $1 AND signal_id = $2', self._count_rows),
                ('SELECT COUNT(*) FROM trades', self._count_trades),
                ('FROM follower_users u JOIN signal_deliveries sd', self._pending),
                ('INSERT INTO open_positions', self._insert_position),
                ('UPDATE follower_users SET billing_cycle_start', self._billing_start)):
            if needle in s:
                return handler(verb, s, args)
        raise AssertionError('FakeDB: unhandled SQL: %s' % s[:160])

    # ---------- hosted_trading_loop statements ----------
    def _error_log(self, verb, s, args):
        api_key, error_type, message, context = args[:4]
        self.error_logs.append({'created_at': self.now(), 'api_key': api_key, 'error_type': error_type,
                                'error_message': message,
                                'context': json.loads(context) if context else None})
        return 'INSERT 0 1'

    def _ack(self, verb, s, args):
        d = self.deliveries.get(args[0])
        if d is not None:
            d['acknowledged'], d['acknowledged_at'] = True, self.now()
        return 'UPDATE %d' % (d is not None)

    def _signal_pk(self, verb, s, args):
        return next((sid for sid, sg in self.signals.items() if sg['signal_id'] == args[0]), None)

    def _count_rows(self, verb, s, args):
        skip = 'not-entered' if "entry_order_id <> 'not-entered'" in s else None
        return sum(1 for r in self.positions.values() if r['user_id'] == args[0] and r['signal_id'] == args[1]
                   and (skip is None or r['entry_order_id'] != skip))

    def _count_trades(self, verb, s, args):
        return 0

    def _insert_position(self, verb, s, args):
        m = re.search(r'INSERT INTO open_positions \((.*?)\) VALUES \((.*)\)$', s)
        cols = [c.strip() for c in m.group(1).split(',')]
        vals = []
        for v in (x.strip() for x in m.group(2).split(',')):
            if v.startswith('$'):
                vals.append(args[int(v[1:]) - 1])
            elif v.upper() == 'NOW()':
                vals.append(self.now())
            else:
                vals.append(v.strip("'"))
        self._ids['positions'] += 1
        row = {'id': self._ids['positions'], 'first_fill_at': None, 'last_fill_at': None}
        row.update(zip(cols, vals))
        self.positions[row['id']] = row
        return 'INSERT 0 1'

    def _billing_start(self, verb, s, args):
        u = self.users.get(args[0])
        if u is not None and u.get('billing_cycle_start') is None:
            u['billing_cycle_start'] = args[1]
        return 'UPDATE 1'

    def _pending(self, verb, s, args):
        """get_pending_signals_batched: unacknowledged deliveries of signals inside the SQL's age window."""
        floor = self.now() - timedelta(minutes=int(re.search(r"INTERVAL '(\d+) minutes'", s).group(1)))
        out = []
        for d in self.deliveries.values():
            sg, u = self.signals[d['signal_id']], self.users[d['user_id']]
            if d['acknowledged'] or not sg['created_at'] > floor or not u['agent_active']:
                continue
            out.append({'user_id': u['id'], 'api_key': u['api_key'], 'email': u['email'],
                        'hl_private_key_encrypted': u['hl_private_key_encrypted'],
                        'hl_wallet_address': u['hl_wallet_address'], 'delivery_id': d['id'],
                        'api_wallet_expires_at': u.get('api_wallet_expires_at'),
                        'signal_id': sg['signal_id'], 'action': sg.get('action', 'BUY'),
                        'symbol': sg.get('symbol', 'ADA/USDT'), 'entry_price': sg.get('entry_price', 0.5),
                        'stop_loss': sg.get('stop_loss', 0.45), 'take_profit': sg.get('take_profit', 0.55),
                        'leverage': 5.0, 'risk_pct': 0.02, 'signal_created_at': sg['created_at']})
            if 'as waiting_row_id' in s:
                waiting = self._hle_waiting_row(verb, s, (u['id'],))
                out[-1]['waiting_row_id'] = waiting[0]['id'] if waiting else None
        return out

    # ---------- entry path statements (tagged hle:) ----------
    def _change(self, row, **changes):
        """Update a dict, remembering the old values for a transaction rollback."""
        old = dict(row)
        row.update(changes)
        if self._undo is not None:
            self._undo.append(lambda: (row.clear(), row.update(old)))

    def _hle_ack(self, verb, s, args):
        d = self.deliveries.get(args[0])
        if d is None or d['acknowledged']:
            return None
        age = re.search(r"INTERVAL '(\d+) minutes'", s)      # each condition only when the SQL carries it
        if age and not self.signals[d['signal_id']]['created_at'] > self.now() - timedelta(minutes=int(age.group(1))):
            return None
        if 'NOT EXISTS (SELECT 1 FROM open_positions' in s and self._hle_waiting_row(verb, s, (d['user_id'],)):
            return None
        self._change(d, acknowledged=True, acknowledged_at=self.now(), executed=True, executed_at=self.now())
        return d['id']

    def _hle_waiting_row(self, verb, s, args):
        rows = [r for r in self.positions.values() if r['user_id'] == args[0] and r['status'] == 'needs_recovery']
        rows.sort(key=lambda r: r['id'], reverse=True)
        return [{k: r[k] for k in ('id', 'status')} for r in rows[:1]]

    def _hle_master_closed(self, verb, s, args):
        mtid = self.signals[args[0]].get('master_trade_id')
        return mtid if mtid is not None and mtid in getattr(self, 'master_closes', {}) else None

    def _hle_ack_release(self, verb, s, args):
        d = self.deliveries.get(args[0])
        if d is None or not d['acknowledged']:
            return 'UPDATE 0'
        self._change(d, acknowledged=False, acknowledged_at=None, executed=False, executed_at=None)
        return 'UPDATE 1'

    def _hle_ack_touch(self, verb, s, args):
        d = self.deliveries.get(args[0])
        if d is None or not d['acknowledged']:
            return None
        self._change(d, acknowledged_at=self.now())
        return d['id']

    def _hle_set_idle(self, verb, s, args):
        return 'SET'

    def _hle_set_wait(self, verb, s, args):
        return 'SET'

    def _hle_lock(self, verb, s, args):
        return None                                            # FakeConn takes the lock before this runs

    def _hle_blocker(self, verb, s, args):
        uid, sig_id, coin = args

        def same(r):
            return sig_id is not None and r['signal_id'] == sig_id

        rows = [r for r in self.positions.values() if r['user_id'] == uid and (
            r['status'] == 'needs_recovery'
            or (r['status'] == 'open' and (r.get('hl_coin') or r['symbol'].split('/')[0]) == coin)
            or (same(r) and r['entry_order_id'] != 'not-entered'))]
        rows.sort(key=lambda r: (same(r), r['id']), reverse=True)
        return [{k: r[k] for k in ('id', 'status', 'signal_id')} for r in rows[:1]]

    def _hle_pre_row(self, verb, s, args):
        back = int(re.search(r"NOW\(\) - INTERVAL '(\d+) second'", s).group(1))
        cols = ('user_id', 'signal_id', 'symbol', 'hl_coin', 'side', 'quantity', 'leverage', 'entry_fill_price',
                'target_tp', 'target_sl')
        self._ids['positions'] += 1
        rid = self._ids['positions']
        row = dict(zip(cols, args), id=rid, entry_order_id='pending-entry', tp_order_id=None, sl_order_id=None,
                   opened_at=self.now() - timedelta(seconds=back), status='needs_recovery', first_fill_at=None,
                   last_fill_at=None, entry_cloids=True if 'entry_cloids' in s else None)
        self.positions[rid] = row
        if self._undo is not None:
            self._undo.append(lambda: self.positions.pop(rid, None))
        return rid

    def _hle_not_entered(self, verb, s, args):
        r = self.positions.get(args[0])
        if r is None or r['status'] != 'needs_recovery' or r['entry_order_id'] != 'pending-entry':
            return 'UPDATE 0'
        r.update(status='closed_manual', entry_order_id='not-entered')
        return 'UPDATE 1'

    def _hle_promote(self, verb, s, args):
        rid, entry, tp, sl, qty, px, opened = args
        r = self.positions.get(rid)
        if r is None or r['status'] not in ACTIVE:
            return None
        r.update(status='open', entry_order_id=entry, tp_order_id=tp, sl_order_id=sl, quantity=qty,
                 entry_fill_price=px, opened_at=opened)
        return rid

    def _hle_recover(self, verb, s, args):
        rid, entry, tp, sl, qty, px = args
        r = self.positions.get(rid)
        if r is None:
            return None
        opened = self.now()
        if entry is None:                                      # no real oid: the marker and opened_at stay
            entry = 'pending-entry' if r['entry_order_id'] == 'not-entered' else r['entry_order_id']
            opened = r['opened_at']
        r.update(status='needs_recovery', entry_order_id=entry, quantity=qty, opened_at=opened,
                 tp_order_id=tp if tp is not None else r['tp_order_id'],
                 sl_order_id=sl if sl is not None else r['sl_order_id'],
                 entry_fill_price=px if px is not None else r['entry_fill_price'])
        return rid

    # ---------- position_guardian statements (tagged) ----------
    def _user_cols(self, uid):
        u = self.users.get(uid, {})
        return {k: u.get(k) for k in ('api_key', 'email', 'hl_private_key_encrypted', 'hl_wallet_address',
                                      'agent_active', 'api_wallet_expires_at')}

    def _recent(self, r):
        return r['status'] in ACTIVE or (r.get('opened_at') and r['opened_at'] > self.now() - timedelta(days=7))

    def _hlg_lane_rows(self, verb, s, args):
        rows = [dict(r, **self._user_cols(r['user_id'])) for r in self.positions.values()
                if r['status'] == 'needs_recovery']
        return sorted(rows, key=lambda r: r['opened_at'])

    def _hlg_user_rows(self, verb, s, args):
        rows = [dict(r) for r in self.positions.values() if r['user_id'] == args[0] and self._recent(r)]
        return sorted(rows, key=lambda r: r['opened_at'], reverse=True)

    def _hlg_pass_users(self, verb, s, args):
        return [dict(user_id=uid, **self._user_cols(uid)) for uid, u in sorted(self.users.items())
                if u.get('hl_private_key_encrypted') is not None]

    def _hlg_pass_rows(self, verb, s, args):
        rows = [dict(r) for r in self.positions.values() if self._recent(r)]
        return sorted(rows, key=lambda r: r['opened_at'], reverse=True)

    def _hlg_busy(self, verb, s, args):
        uid, since = args
        floor = self.now() - timedelta(seconds=180)
        return any(d['user_id'] == uid and d['acknowledged_at'] is not None and d['acknowledged_at'] > floor
                   and (since is None or d['acknowledged_at'] > since) for d in self.deliveries.values())

    def _hlg_past_max_hold(self, verb, s, args):
        hours = int(re.search(r"INTERVAL '(\d+) hours'", s).group(1))
        closed = getattr(self, 'master_closes', {})
        out = []
        for r in self.positions.values():
            if r['status'] != 'open' or r['opened_at'] >= self.now() - timedelta(hours=hours):
                continue
            if 'master_closes' in s and (self.signals.get(r.get('signal_id')) or {}).get('master_trade_id') in closed:
                continue
            if 'FROM error_logs' in s and any(e['error_type'] == 'GUARDIAN_T1_ROW_PAST_MAX_HOLD' and e['context']['row'] == str(r['id'])
                   and e['created_at'] > self.now() - timedelta(hours=24) for e in self.error_logs):
                continue
            out.append(dict({k: r.get(k) for k in ('id', 'user_id', 'symbol', 'hl_coin', 'opened_at')},
                            **{k: self.users[r['user_id']].get(k) for k in ('api_key', 'email')}))
        return out

    def _hlg_ack_left(self, verb, s, args):
        left = [(d['acknowledged_at'] + timedelta(seconds=180) - self.now()).total_seconds()
                for d in self.deliveries.values() if d['user_id'] == args[0] and d['acknowledged_at'] is not None]
        return max((x for x in left if x > 0), default=None)

    def _hlg_signal_left(self, verb, s, args):
        left = [(sg['created_at'] + timedelta(seconds=180) - self.now()).total_seconds() for sg in self.signals.values()]
        return max((x for x in left if x > 0), default=None)

    def _hlg_signal_window(self, verb, s, args):
        floor = self.now() - timedelta(seconds=180)
        return any(sg['created_at'] > floor for sg in self.signals.values())

    def _hlg_close_busy(self, verb, s, args):
        """T1 CLOSE (19.6): a pending close job, or one done within the window in the SQL (CloseDB holds jobs)."""
        uid = args[0]
        window = int(re.search(r"INTERVAL '(\d+) seconds'", s).group(1))
        floor = self.now() - timedelta(seconds=window)
        return any(j['user_id'] == uid and (
            (j['status'] in ('pending', 'deferred') and j.get('pending_cloid') is not None)
            or (self._job_will_run(j) and j.get('last_error') is None and j['updated_at'] > floor)
            or (j['status'] == 'done' and j['updated_at'] > floor))
            for j in getattr(self, 'close_jobs', {}).values())

    def _job_will_run(self, job):
        return job['status'] == 'pending' or (
            job['status'] == 'deferred' and (self.positions.get(job['position_id']) or {}).get('status') == 'open')

    def _hlg_close_waiting(self, verb, s, args):
        job = getattr(self, 'close_jobs', {}).get(args[0])
        return job is not None and self._job_will_run(job)

    def _guarded(self, rid, statuses, **changes):
        r = self.positions.get(rid)
        if r is None or r['status'] not in statuses:
            return 'UPDATE 0'
        r.update(changes)
        return 'UPDATE 1'

    def _hlg_row_open(self, verb, s, args):
        rid, qty, entry_px = args
        r = self.positions.get(rid)
        return self._guarded(rid, ('needs_recovery',), status='open', quantity=qty,
                             entry_fill_price=entry_px if entry_px is not None else (r or {}).get('entry_fill_price'))

    def _hlg_row_status(self, verb, s, args):
        return self._guarded(args[0], ('needs_recovery',), status=args[1], last_fill_at=self.now())

    def _hlg_row_entry(self, verb, s, args):
        r = self.positions.get(args[0])
        if r is None or r['status'] != 'needs_recovery' or r['entry_order_id'] != 'pending-entry':
            return 'UPDATE 0'
        r['entry_order_id'] = args[1]
        return 'UPDATE 1'

    def _hlg_row_settled(self, verb, s, args):
        return self._no_entry_id(args[0], entry_order_id=args[1], quantity=args[2],
                                 **({} if args[3] is None else {'entry_fill_price': args[3]}))

    def _hlg_row_not_entered(self, verb, s, args):
        return self._no_entry_id(args[0], status='closed_manual', entry_order_id='not-entered')

    def _no_entry_id(self, rid, **changes):
        r = self.positions.get(rid)
        if r is None or r['entry_order_id'] not in ('pending-entry', 'unknown', 'unknown-after-exception'):
            return 'UPDATE 0'
        return self._guarded(rid, ('needs_recovery',), **changes)

    def _hlg_row_handover(self, verb, s, args):
        return self._guarded(args[0], ('needs_recovery',), status='open', entry_order_id=args[1], quantity=args[2],
                             **({} if args[3] is None else {'entry_fill_price': args[3]}))

    def _hlg_sold_before(self, verb, s, args):
        return (self.positions.get(args[0]) or {}).get('close_fill_qty')

    def _hlg_row_sold(self, verb, s, args):
        r = self.positions.get(args[0])
        if r is None:
            return 'UPDATE 0'
        counted = float(r.get('close_fill_qty') or 0)
        if not counted and 'exit_hint = CASE' in s:
            r['exit_hint'] = None
        r['close_fill_qty'] = max(counted, float(args[1]))
        return 'UPDATE 1'

    def _hlg_row_sl(self, verb, s, args):
        return self._guarded(args[0], ACTIVE, sl_order_id=args[1])

    def _hlg_row_tp(self, verb, s, args):
        return self._guarded(args[0], ACTIVE, tp_order_id=args[1])


class _Yield:
    def __await__(self):
        yield                                  # not asyncio.sleep: the fast_sleep fixture records sleeps


class FakeConn:
    def __init__(self, db, yields=False):
        self.db, self.yields = db, yields
        self._tx = None                        # {'undo': [...], 'locks': [...]} inside transaction()

    def _hook(self, when, sql):
        if self.db.hook is not None:
            self.db.hook(when, 'db', sql)

    async def _run(self, verb, sql, args):
        if self.yields:
            await _Yield()
        s = ' '.join(sql.split())
        if s.startswith('/* hle:lock */'):
            assert self._tx is not None, 'pg_advisory_xact_lock outside a transaction'
            lock = self.db.entry_locks.setdefault(args[0], asyncio.Lock())
            await lock.acquire()
            self._tx['locks'].append(lock)
        self._hook('before', s)
        self.db._undo = self._tx['undo'] if self._tx else None
        try:
            result = self.db.run(verb, sql, args)
        finally:
            self.db._undo = None
        self._hook('after', s)
        return result

    async def execute(self, sql, *args):
        return await self._run('execute', sql, args)

    async def fetch(self, sql, *args):
        return await self._run('fetch', sql, args)

    async def fetchrow(self, sql, *args):
        rows = await self._run('fetch', sql, args)
        return rows[0] if rows else None

    async def fetchval(self, sql, *args):
        return await self._run('fetchval', sql, args)

    @asynccontextmanager
    async def transaction(self, isolation=None):
        tx = self._tx = {'undo': [], 'locks': []}
        try:
            try:
                self._hook('before', 'BEGIN')
                self._hook('after', 'BEGIN')
                yield
                self._hook('before', 'COMMIT')
            except BaseException:
                for undo in reversed(tx['undo']):
                    undo()
                raise
            self._hook('after', 'COMMIT')
        finally:
            self._tx = None
            for lock in tx['locks']:
                lock.release()


class FakePool:
    def __init__(self, db=None, yields=False):
        self.db = db if db is not None else FakeDB()
        self.yields = yields

    @asynccontextmanager
    async def acquire(self):
        if self.yields:
            await _Yield()
        yield FakeConn(self.db, self.yields)
