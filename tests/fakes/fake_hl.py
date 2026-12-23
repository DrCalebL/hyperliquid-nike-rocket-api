"""
Offline Hyperliquid SDK + eth_account stubs for the HL follower tests (Wave 1, spec C47).

Importing this module installs stub modules into sys.modules (hyperliquid, hyperliquid.info,
hyperliquid.exchange, hyperliquid.utils, hyperliquid.utils.constants, eth_account), so it must be imported
BEFORE hosted_trading_loop / order_utils / position_monitor / position_guardian / follower_endpoints.
Every stub call is served by the current FakeVenue (fake_hl.VENUE, set by the `venue` fixture), which models:
- frontendOpenOrders rows incl. position TP/SL rows (isPositionTpsl True, sz '0.0'), int oids, int-only cancel;
- user_state without position times; user_fills_by_time rows with dir / startPosition / oid;
- an HL weight counter (constructor requests included), an ordered call log, and a constructor log that
  records whether meta= / spot_meta= were passed (without both the SDK makes 2 requests = 40 weight);
- unified accounts: acct keys 'mode', 'spot_usdc', 'margin_used', 'maintenance', 'foreign_hold', 'foreign_maint',
  'spot_perp_state' (extra keys merged into the spot reply, for odd shapes); all 0 / absent unless set;
- client order ids: orderStatus by cloid / oid, expiresAfter (checked when the order LANDS), cancel_by_cloid, and
  `fault(kind)` for the next order: '429', 'never_landed', 'accepted_then_raised', 'landed_late' (queued until
  land_late()), 'unreadable' (accepted, 200 with a body that is not JSON); `ioc_fill_cap` makes IOCs fill partially.
Tests import the fixtures `venue` and `fast_sleep` from here.
"""
import asyncio
import hashlib
import sys
import types
from datetime import datetime, timedelta, timezone

import pytest

MAINNET_API_URL = 'https://api.hyperliquid.xyz'
TESTNET_API_URL = 'https://api.hyperliquid-testnet.xyz'
WEIGHTS = {'user_state': 2, 'all_mids': 2, 'open_orders': 20, 'frontend_open_orders': 20, 'user_fills': 20,
           'user_fills_by_time': 20, 'meta': 20, 'spot_meta': 20, 'meta_and_asset_ctxs': 20,
           'order': 1, 'cancel': 1, 'update_leverage': 1, 'query_order_by_cloid': 2, 'query_order_by_oid': 2,
           'user_role': 60, 'query_user_abstraction_state': 20, 'cancel_by_cloid': 1, 'spot_user_state': 2}
VENUE = None


def ok_status(status):
    return {'status': 'ok', 'response': {'type': 'order', 'data': {'statuses': [status]}}}


def err_status(msg):
    return ok_status({'error': msg})


class ClientError(Exception):
    """Mirrors hyperliquid.utils.error.ClientError (an HTTP 4xx, raised before any matching)."""

    def __init__(self, status_code, error_code=None, error_message='', header=None, error_data=None):
        super().__init__(status_code, error_message)
        self.status_code = status_code


class Cloid:
    """Mirrors hyperliquid.utils.types.Cloid."""

    def __init__(self, raw_cloid):
        if raw_cloid[:2] != '0x' or len(raw_cloid[2:]) != 32:
            raise TypeError('cloid is not 16 bytes of hex')
        self._raw_cloid = raw_cloid

    @staticmethod
    def from_str(cloid):
        return Cloid(cloid)

    def to_raw(self):
        return self._raw_cloid


class FakeVenue:
    """One fake Hyperliquid venue: accounts keyed by address."""

    def __init__(self):
        self.accounts = {}
        self.mids = {'ADA': 0.5, 'BTC': 60000.0}
        self.marks = dict(self.mids)
        self.volumes = {}          # coin -> dayNtlVlm in the asset contexts (absent unless set)
        self.meta = {'universe': [{'name': 'ADA', 'szDecimals': 0, 'maxLeverage': 10},
                                  {'name': 'BTC', 'szDecimals': 5, 'maxLeverage': 40}]}
        self.spot = {'universe': [], 'tokens': []}
        self.calls = []            # (target, name, args) in call order; target 'info' | 'exchange' | 'ctor'
        self.weight = 0
        self.ctors = []            # ('Info' | 'Exchange', {'meta': bool, 'spot_meta': bool, 'account_address': ...})
        self.ctor_requests = 0
        self.now_ms = 1_790_000_000_000
        self._scripts = {}
        self._oid = 1000
        self.cloid_orders = {}     # cloid -> the order object orderStatus returns, plus 'status' / 'account'
        self.oid_orders = {}       # oid -> the same record (also orders sent without a cloid)
        self.faults = []           # fault kinds for the next order() calls, first in first out
        self.late = []             # [(account, args, cloid, expires_after)] queued by 'landed_late'
        self.ioc_fill_cap = None   # the most one IOC fills
        self._sending = (None, None)   # (cloid, expires_after) of the order() being served

    # ---------- account model ----------
    def acct(self, address):
        return self.accounts.setdefault(address, {'positions': {}, 'orders': [], 'fills': [], 'equity': 10000.0})

    def set_position(self, address, coin, szi, entry_px=None):
        a = self.acct(address)
        if not szi:
            a['positions'].pop(coin, None)
        else:
            px = entry_px if entry_px is not None else self.mids.get(coin, 1.0)
            a['positions'][coin] = {'szi': float(szi), 'entryPx': float(px)}

    def szi(self, address, coin):
        p = self.acct(address)['positions'].get(coin)
        return p['szi'] if p else 0.0

    def next_oid(self):
        self._oid += 1
        return self._oid

    def add_order(self, address, coin, side, sz, trigger_px, order_type='Stop Market', reduce_only=True,
                  position_tpsl=False, limit_px=None, oid=None):
        """side 'A' = sell (exit of a long), 'B' = buy. Returns the int oid."""
        oid = oid if oid is not None else self.next_oid()
        self.acct(address)['orders'].append({
            'coin': coin, 'side': side, 'limitPx': str(limit_px if limit_px is not None else trigger_px),
            'sz': '0.0' if position_tpsl else str(float(sz)), 'origSz': str(float(sz)), 'oid': oid,
            'timestamp': self.now_ms, 'triggerCondition': 'N/A', 'isTrigger': True, 'triggerPx': str(trigger_px),
            'children': [], 'isPositionTpsl': bool(position_tpsl), 'reduceOnly': bool(reduce_only),
            'orderType': order_type, 'tif': None, 'cloid': None})
        return oid

    def orders(self, address, coin=None):
        return [o for o in self.acct(address)['orders'] if coin is None or o['coin'] == coin]

    def external_cancel(self, address, oid):
        a = self.acct(address)
        self._set_status(oid, 'canceled')
        a['orders'] = [o for o in a['orders'] if o['oid'] != oid]

    def add_fill(self, address, coin, side, sz, px, dir_, time_ms, oid, start_position=0.0):
        self.acct(address)['fills'].append({
            'coin': coin, 'px': str(px), 'sz': str(sz), 'side': side, 'time': int(time_ms),
            'startPosition': str(start_position), 'dir': dir_, 'closedPnl': '0.0', 'hash': '0x0', 'oid': oid,
            'crossed': True, 'fee': '0.0', 'tid': self.next_oid(), 'feeToken': 'USDC'})
        if isinstance(oid, int) and oid not in self.oid_orders:     # HL knows the order of every fill
            self._record(oid, address, coin, side == 'B', sz, 0.0, px, 'filled', None)

    def script(self, name, fn, times=None):
        """fn(*args) -> response | exception instance (raised) | NotImplemented (fall through to the default)."""
        self._scripts.setdefault(name, []).append({'fn': fn, 'times': times})

    def names(self, target=None):
        return [n for t, n, _ in self.calls if target is None or t == target]

    def order_calls(self):
        return [a for t, n, a in self.calls if n == 'order']

    # ---------- request plumbing ----------
    def request(self, target, name, args):
        self.calls.append((target, name, args))
        self.weight += WEIGHTS.get(name, 0)
        result = NotImplemented
        for s in list(self._scripts.get(name, [])):
            r = s['fn'](*args)
            if r is NotImplemented:
                continue
            if s['times'] is not None:
                s['times'] -= 1
                if s['times'] <= 0:
                    self._scripts[name].remove(s)
            result = r
            break
        if result is NotImplemented:
            result = getattr(self, '_default_' + name)(*args)
        if isinstance(result, BaseException):
            raise result
        if name in ('user_fills', 'user_fills_by_time') and isinstance(result, list):
            self.weight += len(result) // 20
        return result

    def ctor_request(self, name):
        self.ctor_requests += 1
        return self.request('ctor', name, ())

    def fault(self, kind, times=1):
        self.faults += [kind] * times

    def land_late(self):
        """Deliver the queued 'landed_late' orders now; one past its expiry is dropped by the venue."""
        queued, self.late = self.late, []
        return [self._execute_order(*args, cloid=cloid, expires_after=expires) for args, cloid, expires in queued]

    def _record(self, oid, account, coin, is_buy, sz, remaining, limit_px, status, cloid):
        rec = {'account': account, 'coin': coin, 'side': 'B' if is_buy else 'A', 'limitPx': str(limit_px),
               'sz': str(float(remaining)), 'origSz': str(float(sz)), 'oid': oid, 'timestamp': self.now_ms,
               'cloid': cloid, 'status': status}
        self.oid_orders[oid] = rec
        if cloid is not None:
            self.cloid_orders[cloid] = rec

    def _set_status(self, oid, status):
        if oid in self.oid_orders:
            self.oid_orders[oid]['status'] = status

    def _order_status(self, rec, user):
        if rec is None or rec['account'] != user:
            return {'status': 'unknownOid'}
        order = {k: v for k, v in rec.items() if k not in ('account', 'status')}
        return {'status': 'order', 'order': {'order': order, 'status': rec['status'],
                                             'statusTimestamp': self.now_ms}}

    # ---------- info defaults ----------
    def _default_user_state(self, address, dex=''):
        a = self.acct(address)
        positions = [{'type': 'oneWay', 'position': {'coin': c, 'szi': repr(p['szi']), 'entryPx': repr(p['entryPx'])}}
                     for c, p in a['positions'].items()]
        if a.get('mode') != 'unifiedAccount':
            return {'assetPositions': positions,
                    'marginSummary': {'accountValue': str(a['equity']), 'totalMarginUsed': '0.0'},
                    'withdrawable': str(a['equity'])}
        for row in positions:       # the money fields are only the slice locked on this dex
            pos = row['position']
            pos['leverage'] = {'type': 'cross', 'value': 10}
            pos['marginUsed'] = str(abs(float(pos['szi'])) * float(pos['entryPx']) / 10)
        used = str(a.get('margin_used', 0))
        return {'assetPositions': positions, 'marginSummary': {'accountValue': used, 'totalMarginUsed': used},
                'withdrawable': '0.0', 'crossMaintenanceMarginUsed': str(a.get('maintenance', 0))}

    def _default_spot_user_state(self, address):
        a = self.acct(address)
        if a.get('mode') != 'unifiedAccount':
            return dict({'balances': []}, **a.get('spot_perp_state', {}))
        total = a.get('spot_usdc', 0)
        return dict({'balances': [{'coin': 'USDC', 'token': 0, 'total': str(total),
                                   'hold': str(a.get('margin_used', 0) + a.get('foreign_hold', 0)),
                                   'entryNtl': '0.0'}],
                     'tokenToAvailableAfterMaintenance': [
                         [0, str(total - a.get('maintenance', 0) - a.get('foreign_maint', 0))]]},
                    **a.get('spot_perp_state', {}))

    def _default_open_orders(self, address, dex=''):
        return [{k: o[k] for k in ('coin', 'limitPx', 'oid', 'side', 'sz', 'timestamp')}
                for o in self.acct(address)['orders']]

    def _default_frontend_open_orders(self, address, dex=''):
        return [dict(o) for o in self.acct(address)['orders']]

    def _default_all_mids(self, dex=''):
        return {c: str(p) for c, p in self.mids.items()}

    def _default_meta(self, dex=''):
        return self.meta

    def _default_spot_meta(self):
        return self.spot

    def _default_meta_and_asset_ctxs(self):
        return [self.meta, [dict({'markPx': str(self.marks.get(u['name'], 0))},
                                 **({'dayNtlVlm': str(self.volumes[u['name']])} if u['name'] in self.volumes else {}))
                            for u in self.meta['universe']]]

    def _default_user_fills(self, address):
        return [dict(f) for f in self.acct(address)['fills']]

    def _default_user_fills_by_time(self, address, start_time, end_time=None, aggregate_by_time=False):
        return [dict(f) for f in self.acct(address)['fills'] if f['time'] >= start_time][:2000]

    def _default_query_order_by_cloid(self, user, cloid):
        return self._order_status(self.cloid_orders.get(cloid), user)

    def _default_query_order_by_oid(self, user, oid):
        return self._order_status(self.oid_orders.get(oid), user)

    def _default_user_role(self, user):
        return {'role': 'user'}

    def _default_query_user_abstraction_state(self, user):
        return self.acct(user).get('mode', 'disabled')

    # ---------- exchange defaults ----------
    def _default_order(self, account, coin, is_buy, sz, limit_px, order_type, reduce_only=False):
        args = (account, coin, is_buy, sz, limit_px, order_type, reduce_only)
        cloid, expires_after = self._sending
        fault = self.faults.pop(0) if self.faults else None
        if fault == '429':
            return ClientError(429, None, 'rate limited')
        if fault == 'never_landed':
            return TimeoutError('read timed out')
        if fault == 'landed_late':
            self.late.append((args, cloid, expires_after))
            return TimeoutError('read timed out')
        result = self._execute_order(*args, cloid=cloid, expires_after=expires_after)
        if fault == 'accepted_then_raised':
            return TimeoutError('read timed out')
        if fault == 'unreadable':
            return {'error': 'Could not parse JSON: <html>'}
        return result

    def _execute_order(self, account, coin, is_buy, sz, limit_px, order_type, reduce_only=False, cloid=None,
                       expires_after=None):
        if expires_after is not None and self.now_ms > expires_after:
            return {'status': 'err', 'response': 'Order has expired'}
        oid = self.next_oid()
        if 'limit' in order_type:                                   # IOC entry / reduce-only close
            cur = self.szi(account, coin)
            delta = float(sz) if is_buy else -float(sz)
            if reduce_only:
                if cur == 0 or (cur > 0) == is_buy:
                    return err_status('Reduce only order would increase position. asset=0')
                delta = max(-abs(cur), min(abs(cur), delta))
            if self.ioc_fill_cap is not None:
                delta = max(-self.ioc_fill_cap, min(self.ioc_fill_cap, delta))
            new = cur + delta
            entry = limit_px if cur == 0 else self.acct(account)['positions'][coin]['entryPx']
            self.set_position(account, coin, new, entry)
            opening = cur == 0 or (cur > 0) == is_buy
            dir_ = ('Open ' if opening else 'Close ') + ('Long' if (is_buy if opening else not is_buy) else 'Short')
            self.add_fill(account, coin, 'B' if is_buy else 'A', abs(delta), limit_px, dir_, self.now_ms, oid, cur)
            self._record(oid, account, coin, is_buy, sz, float(sz) - abs(delta), limit_px, 'filled', cloid)
            return ok_status({'filled': {'totalSz': str(abs(delta)), 'avgPx': str(limit_px), 'oid': oid}})
        trig = order_type['trigger']
        if trig['tpsl'] == 'sl':
            kind = 'Stop Market' if trig['isMarket'] else 'Stop Limit'
        else:
            kind = 'Take Profit Market' if trig['isMarket'] else 'Take Profit Limit'
        self.add_order(account, coin, 'B' if is_buy else 'A', sz, trig['triggerPx'], kind, reduce_only,
                       limit_px=limit_px, oid=oid)
        self.acct(account)['orders'][-1]['cloid'] = cloid
        self._record(oid, account, coin, is_buy, sz, sz, limit_px, 'open', cloid)
        return ok_status({'resting': {'oid': oid}})

    def _default_cancel(self, account, coin, oid):
        if not isinstance(oid, int) or isinstance(oid, bool):
            raise TypeError('HL cancel requires an int oid, got %r' % (oid,))
        a = self.acct(account)
        for o in a['orders']:
            if o['oid'] == oid and o['coin'] == coin:
                a['orders'].remove(o)
                self._set_status(oid, 'canceled')
                return {'status': 'ok', 'response': {'type': 'cancel', 'data': {'statuses': ['success']}}}
        return {'status': 'ok', 'response': {'type': 'cancel', 'data': {'statuses': [
            {'error': 'Order was never placed, already canceled, or filled. asset=0'}]}}}

    def _default_cancel_by_cloid(self, account, coin, cloid):
        rec = self.cloid_orders.get(cloid)
        if rec is None or rec['account'] != account:
            return {'status': 'ok', 'response': {'type': 'cancel', 'data': {'statuses': [
                {'error': 'Order was never placed, already canceled, or filled. asset=0'}]}}}
        return self._default_cancel(account, coin, rec['oid'])

    def _default_update_leverage(self, account, leverage, coin, is_cross=True):
        return {'status': 'ok', 'response': {'type': 'default'}}


# ---------------- SDK stubs ----------------
class Info:
    def __init__(self, base_url=None, skip_ws=False, meta=None, spot_meta=None, perp_dexs=None, timeout=None):
        VENUE.ctors.append(('Info', {'meta': meta is not None, 'spot_meta': spot_meta is not None}))
        if spot_meta is None:
            VENUE.ctor_request('spot_meta')
        if meta is None:
            VENUE.ctor_request('meta')
        self.base_url = base_url

    def user_state(self, address, dex=''):
        return VENUE.request('info', 'user_state', (address,))

    def open_orders(self, address, dex=''):
        return VENUE.request('info', 'open_orders', (address,))

    def frontend_open_orders(self, address, dex=''):
        return VENUE.request('info', 'frontend_open_orders', (address,))

    def all_mids(self, dex=''):
        return VENUE.request('info', 'all_mids', ())

    def meta(self, dex=''):
        return VENUE.request('info', 'meta', ())

    def spot_meta(self):
        return VENUE.request('info', 'spot_meta', ())

    def meta_and_asset_ctxs(self):
        return VENUE.request('info', 'meta_and_asset_ctxs', ())

    def user_fills(self, address):
        return VENUE.request('info', 'user_fills', (address,))

    def user_fills_by_time(self, address, start_time, end_time=None, aggregate_by_time=False):
        return VENUE.request('info', 'user_fills_by_time', (address, start_time))

    def query_order_by_cloid(self, user, cloid):
        return VENUE.request('info', 'query_order_by_cloid', (user, cloid.to_raw()))

    def query_order_by_oid(self, user, oid):
        return VENUE.request('info', 'query_order_by_oid', (user, oid))

    def spot_user_state(self, address):
        return VENUE.request('info', 'spot_user_state', (address,))

    def user_role(self, user):
        return VENUE.request('info', 'user_role', (user,))

    def query_user_abstraction_state(self, user):
        return VENUE.request('info', 'query_user_abstraction_state', (user,))


class Exchange:
    def __init__(self, wallet, base_url=None, meta=None, vault_address=None, account_address=None,
                 spot_meta=None, perp_dexs=None, timeout=None):
        VENUE.ctors.append(('Exchange', {'meta': meta is not None, 'spot_meta': spot_meta is not None,
                                         'account_address': account_address}))
        if spot_meta is None:
            VENUE.ctor_request('spot_meta')
        if meta is None:
            VENUE.ctor_request('meta')
        self.wallet = wallet
        self.account = account_address or wallet.address
        self.expires_after = None

    def set_expires_after(self, expires_after):
        self.expires_after = expires_after

    def order(self, name, is_buy, sz, limit_px, order_type, reduce_only=False, cloid=None, builder=None):
        VENUE._sending = (None if cloid is None else cloid.to_raw(), self.expires_after)
        return VENUE.request('exchange', 'order', (self.account, name, is_buy, sz, limit_px, order_type, reduce_only))

    def cancel_by_cloid(self, name, cloid):
        return VENUE.request('exchange', 'cancel_by_cloid', (self.account, name, cloid.to_raw()))

    def cancel(self, name, oid):
        return VENUE.request('exchange', 'cancel', (self.account, name, oid))

    def update_leverage(self, leverage, name, is_cross=True):
        return VENUE.request('exchange', 'update_leverage', (self.account, leverage, name, is_cross))


class ExchangeNoMeta(Exchange):
    """An older SDK whose Exchange(...) takes no meta / spot_meta (R3-M3 fallback path)."""

    def __init__(self, wallet, base_url=None, vault_address=None, account_address=None):
        super().__init__(wallet, base_url, None, vault_address, account_address, None)


class LocalAccount:
    def __init__(self, key):
        self.key = key
        self.address = '0x' + hashlib.sha256(str(key).encode()).hexdigest()[:40]


class Account:
    @staticmethod
    def from_key(key):
        return LocalAccount(key)


class World:
    """One clock for a guardian test: FakeDB NOW() (naive UTC), the guardian's _epoch / _clock / _sleep and the
    venue's fill timestamps advance together. `on_sleep` callables run whenever the guardian sleeps."""

    def __init__(self, guardian, db, venue, start=datetime(2026, 9, 28, 12, 0, 0)):
        self.g, self.db, self.venue = guardian, db, venue
        self.t, self.mono, self.on_sleep, self.slept = start, 1000.0, [], []
        self._sync()
        guardian._epoch = self.epoch
        guardian._clock = lambda: self.mono
        guardian._sleep = self.sleep

    def _sync(self):
        self.db.clock = self.t
        self.venue.now_ms = int(self.epoch() * 1000)

    def epoch(self):
        return self.t.replace(tzinfo=timezone.utc).timestamp()

    def advance(self, seconds):
        self.t += timedelta(seconds=seconds)
        self.mono += seconds
        self._sync()

    async def sleep(self, seconds):
        self.slept.append(seconds)
        for fn in list(self.on_sleep):
            fn()
        self.advance(seconds)
        await asyncio.sleep(0)


def install():
    """Register the stubs in sys.modules (idempotent)."""
    if getattr(sys.modules.get('hyperliquid'), '__fake__', False):
        return
    hl = types.ModuleType('hyperliquid')
    hl.__fake__ = True
    hl.__path__ = []
    info = types.ModuleType('hyperliquid.info')
    info.Info = Info
    exchange = types.ModuleType('hyperliquid.exchange')
    exchange.Exchange = Exchange
    utils = types.ModuleType('hyperliquid.utils')
    utils.__path__ = []
    constants = types.ModuleType('hyperliquid.utils.constants')
    constants.MAINNET_API_URL = MAINNET_API_URL
    constants.TESTNET_API_URL = TESTNET_API_URL
    utils.constants = constants
    types_mod = types.ModuleType('hyperliquid.utils.types')
    types_mod.Cloid = Cloid
    utils.types = types_mod
    hl.info, hl.exchange, hl.utils = info, exchange, utils
    eth = types.ModuleType('eth_account')
    eth.Account = Account
    sys.modules.update({'hyperliquid': hl, 'hyperliquid.info': info, 'hyperliquid.exchange': exchange,
                        'hyperliquid.utils': utils, 'hyperliquid.utils.constants': constants, 'hyperliquid.utils.types': types_mod,
                        'eth_account': eth})


install()


@pytest.fixture
def venue():
    """A fresh FakeVenue for the test, and an empty hl_rate meter."""
    global VENUE
    import hl_rate
    VENUE = FakeVenue()
    htl = sys.modules.get('hosted_trading_loop')
    getattr(htl, 'unproven_sales', {}).clear()      # held rows are per process; row ids restart per test
    with hl_rate._lock:
        hl_rate._events.clear()
    yield VENUE
    VENUE = None


@pytest.fixture
def notes(monkeypatch):
    """Captures notify_admin from every already-imported app module: list of (title, level, details)."""
    sent = []

    async def _notify(title, details, level='warning'):
        sent.append((title, level, details))
        return True

    for name in ('order_utils', 'hosted_trading_loop', 'position_guardian'):
        mod = sys.modules.get(name)
        if mod is not None and hasattr(mod, 'notify_admin'):
            monkeypatch.setattr(mod, 'notify_admin', _notify)
    return sent


@pytest.fixture
def creds(monkeypatch):
    """Sets CREDENTIALS_ENCRYPTION_KEY; returns encrypt(private_key) -> the Fernet ciphertext stored in follower_users."""
    from cryptography.fernet import Fernet
    key = Fernet.generate_key()
    monkeypatch.setenv('CREDENTIALS_ENCRYPTION_KEY', key.decode())
    monkeypatch.setenv('ENTRY_USER_ALLOWLIST', '*')   # parity 1.6: unset = nobody is entered
    cipher = Fernet(key)
    return lambda private_key: cipher.encrypt(private_key.encode()).decode()


@pytest.fixture
def fast_sleep(monkeypatch):
    """asyncio.sleep that only yields once; the requested delays are recorded in the returned list."""
    real_sleep = asyncio.sleep
    slept = []

    async def _fast(delay, result=None):
        slept.append(delay)
        await real_sleep(0)
        return result

    monkeypatch.setattr(asyncio, 'sleep', _fast)
    return slept
