"""
In-memory close-path tables for the T1 CLOSE tests (spec massive-rocket-algos 2026-10-06-t1-live-design.md 19.6/19.7).

CloseDB extends fake_pool.FakeDB with master_closes / close_jobs and routes the close-path statements, which carry a
'/* t1c:<name> */' tag (hosted_trading_loop execute_close, position_monitor's exit-hint read), plus the untagged
position_monitor statements a recorded close runs (INSERT INTO trades, the follower_users stats UPDATE, the
'closed' UPDATE). Everything else goes to FakeDB unchanged, so unknown SQL still fails loudly.
"""
import re
from datetime import timedelta

from tests.fakes.fake_pool import FakeDB, _add, row_for

OPEN_JOB = ('pending', 'deferred')
ACTIVE = ('open', 'needs_recovery')


class CloseDB(FakeDB):
    def __init__(self):
        super().__init__()
        self.master_closes = {}        # master_trade_id -> row
        self.close_jobs = {}           # position_id -> row
        self.user_stats = []           # (user_id, profit) of the monitor's follower_users UPDATE

    # ---------- test helpers ----------
    def add_master_close(self, master_trade_id, side='BUY', symbol='ADA/USDT', reason='time_exit'):
        mc = {'master_trade_id': master_trade_id, 'symbol': symbol, 'side': side, 'reason': reason,
              'master_closed_ms': 1_790_000_000_000, 'received_at': self.now(), 'matched': 0}
        self.master_closes[master_trade_id] = mc
        return mc

    def add_job(self, position_id, user_id, master_trade_id, status='pending', attempts=0, created_at=None):
        job = {'position_id': position_id, 'user_id': user_id, 'master_trade_id': master_trade_id,
               'status': status, 'attempts': attempts, 'last_error': None, 'pending_cloid': None, 'pending_qty': None,
               'created_at': created_at or self.now(), 'updated_at': created_at or self.now()}
        self.close_jobs[position_id] = job
        return job

    def job(self, position_id):
        return self.close_jobs[position_id]

    # ---------- routing ----------
    def run(self, verb, sql, args):
        s = ' '.join(sql.split())
        tag = re.match(r'/\* t1c:(\w+) \*/', s)
        monitor = next((h for needle, h in (
            ('INSERT INTO trades', self._insert_trade),
            ('UPDATE follower_users SET total_trades', self._user_stats),
            ("UPDATE open_positions SET status = 'closed'", self._mark_closed)) if needle in s), None)
        if not tag and monitor is None:
            return super().run(verb, sql, args)
        self.log.append((verb, s, args))
        for i, (needle, exc) in enumerate(self.fail_next):
            if needle in s:
                del self.fail_next[i]
                raise exc
        if tag:
            return getattr(self, '_t1c_' + tag.group(1))(verb, s, args)
        return monitor(verb, s, args)

    # ---------- hosted_trading_loop close path ----------
    def _t1c_jobs(self, verb, s, args):
        out = []
        for job in sorted(self.close_jobs.values(), key=lambda j: j['created_at']):
            if job['status'] not in OPEN_JOB:
                continue
            mc = self.master_closes[job['master_trade_id']]
            u = self.users.get(job['user_id'], {})
            out.append({'position_id': job['position_id'], 'user_id': job['user_id'],
                        'master_trade_id': job['master_trade_id'], 'job_status': job['status'],
                        'attempts': job['attempts'],
                        'age_s': (self.now() - job['created_at']).total_seconds(),
                        'payload_side': mc['side'], 'payload_symbol': mc['symbol'],
                        'payload_reason': mc.get('reason', 'time_exit'),
                        'api_key': u.get('api_key'), 'email': u.get('email'),
                        'hl_private_key_encrypted': u.get('hl_private_key_encrypted'),
                        'hl_wallet_address': u.get('hl_wallet_address'), 'agent_active': u.get('agent_active'),
                        'access_granted': u.get('access_granted'), 'credentials_set': u.get('credentials_set'),
                        'pending_invoice_id': u.get('pending_invoice_id'),
                        'invoice_due_date': u.get('invoice_due_date'),
                        'pending_cloid': job.get('pending_cloid'), 'pending_qty': job.get('pending_qty')})
        return out

    def _t1c_sweep(self, verb, s, args):
        added = 0
        for r in list(self.positions.values()):
            sg = self.signals.get(r.get('signal_id')) or {}
            mid = sg.get('master_trade_id')
            if "COALESCE(op.kind, 't1') <> 'hold'" in s and r.get('kind') == 'hold':
                continue
            if r['status'] in ACTIVE and mid in self.master_closes and r['id'] not in self.close_jobs:
                self.add_job(r['id'], r['user_id'], mid)
                added += 1
        return 'INSERT 0 %d' % added

    def _t1c_row(self, verb, s, args):
        r = self.positions.get(args[0])
        if r is None:
            return []
        out = row_for(r, s)
        if 'AS kind' in s:
            out['kind'] = r.get('kind') or 't1'
        return [out]

    def _t1c_rearm(self, verb, s, args):
        statuses = re.search(r"cj\.status IN \(([^)]*)\)", s)
        statuses = None if statuses is None else re.findall(r"'(\w+)'", statuses.group(1))
        hours = re.search(r"cj\.updated_at < NOW\(\) - INTERVAL '(\d+) hours?'", s)
        unlike = re.search(r"NOT LIKE '([^']+)'", s)
        if unlike:                                             # SQL LIKE: % any run, _ one character
            unlike = re.compile(''.join({'%': '.*', '_': '.'}.get(c, re.escape(c)) for c in unlike.group(1)), re.S)
        out = []
        for pid, job in self.close_jobs.items():
            r = self.positions.get(pid)
            if r is None or ('mc.master_trade_id = cj.master_trade_id' in s
                             and job['master_trade_id'] not in self.master_closes):
                continue
            if "op.kind = 'hold'" in s and r.get('kind') != 'hold':
                continue
            if "op.status IN ('open', 'needs_recovery')" in s and r['status'] not in ACTIVE:
                continue
            if statuses is not None and job['status'] not in statuses:
                continue
            if hours and not job['updated_at'] < self.now() - timedelta(hours=int(hours.group(1))):
                continue
            if unlike and unlike.fullmatch(job.get('last_error') or ''):
                continue
            job.update(status='pending', attempts=0, created_at=self.now(), updated_at=self.now(),
                       last_error='re-armed')
            out.append({'position_id': pid})
        return out if verb != 'execute' else 'UPDATE %d' % len(out)

    def _t1c_hold_late(self, verb, s, args):
        hours = re.search(r"mc\.received_at < NOW\(\) - INTERVAL '(\d+) hours?'", s)
        out = []
        for r in self.positions.values():
            mtid = (self.signals.get(r.get('signal_id')) or {}).get('master_trade_id')
            mc = self.master_closes.get(mtid)
            if mc is None or ("op.kind = 'hold'" in s and r.get('kind') != 'hold'):
                continue
            if "op.status IN ('open', 'needs_recovery')" in s and r['status'] not in ACTIVE:
                continue
            if hours and not mc['received_at'] < self.now() - timedelta(hours=int(hours.group(1))):
                continue
            u = self.users.get(r['user_id'], {})
            out.append({'id': r['id'], 'user_id': r['user_id'], 'master_trade_id': mtid,
                        'api_key': u.get('api_key'), 'email': u.get('email')})
        return out

    def _t1c_job_set(self, verb, s, args):
        pid, status, attempts, error = args
        job = self.close_jobs.get(pid)
        if job is None or job['status'] not in OPEN_JOB:
            return 'UPDATE 0'
        job.update(status=status, attempts=attempts, last_error=error, updated_at=self.now())
        return 'UPDATE 1'

    def _undoable(self, row, keys):
        """Inside FakeConn.transaction(): restore these columns if it does not commit."""
        undo = getattr(self, '_undo', None)
        if undo is not None:
            old = {k: row.get(k) for k in keys}
            undo.append(lambda: row.update(old))

    def _t1c_job_start(self, verb, s, args):
        job = self.close_jobs.get(args[0])
        if job is None or job['status'] not in OPEN_JOB:
            return 'UPDATE 0'
        job.update(last_error=None, updated_at=self.now())
        return 'UPDATE 1'

    def _t1c_pending_set(self, verb, s, args):
        pid, cloid, qty, counted = args
        job = self.close_jobs.get(pid)
        row = self.positions.get(pid)
        if (job is None or job['status'] not in OPEN_JOB or job.get('pending_cloid') is not None
                or row is None or float(row.get('close_fill_qty') or 0) != float(counted)):
            return None if verb == 'fetchval' else []
        job.update(pending_cloid=cloid, pending_qty=qty, updated_at=self.now())
        return pid if verb == 'fetchval' else [{'position_id': pid}]

    def _t1c_pending_clear(self, verb, s, args):
        pid, cloid = args
        job = self.close_jobs.get(pid)
        if job is None or job.get('pending_cloid') != cloid:
            return None if verb == 'fetchval' else []
        self._undoable(job, ('pending_cloid', 'pending_qty'))
        job.update(pending_cloid=None, pending_qty=None, updated_at=self.now())
        return pid if verb == 'fetchval' else [{'position_id': pid}]

    def _t1c_hint(self, verb, s, args):
        r = self.positions.get(args[0])
        if r is None or r['status'] not in ACTIVE:
            return 'UPDATE 0'
        r['exit_hint'] = args[1] if len(args) > 1 else 'TIME'
        return 'UPDATE 1'

    def _t1c_fill(self, verb, s, args):
        r = self.positions.get(args[0])
        if r is None:
            return 'UPDATE 0'
        cols = ('close_fill_qty',) + (('close_job_fill_qty',) if 'close_job_fill_qty' in s else ())
        self._undoable(r, cols)
        for col in cols:
            r[col] = _add(r.get(col), args[1])
        return 'UPDATE 1'

    # ---------- position_monitor ----------
    def _t1c_exit_hint(self, verb, s, args):
        r = self.positions.get(args[0])
        if not r:
            return []
        cols = ('exit_hint', 'close_fill_qty') + (('close_job_fill_qty',) if 'close_job_fill_qty' in s else ())
        return [{k: r.get(k) for k in cols}]

    def _insert_trade(self, verb, s, args):
        cols = ('user_id', 'signal_id', 'trade_id', 'hl_order_id', 'opened_at', 'closed_at', 'symbol', 'side',
                'entry_price', 'exit_price', 'position_size', 'leverage', 'profit_usd', 'profit_percent',
                'exit_type', 'fee_charged', 'notes')
        self.trades.append(dict(zip(cols, args)))
        return 'INSERT 0 1'

    def _user_stats(self, verb, s, args):
        self.user_stats.append((args[1], args[0]))
        return 'UPDATE 1'

    def _mark_closed(self, verb, s, args):
        r = self.positions.get(args[0])
        if r is not None:
            r['status'], r['last_fill_at'] = 'closed', self.now()
        return 'UPDATE %d' % (r is not None)
