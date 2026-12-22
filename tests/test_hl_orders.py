"""
Parity wave 1, tasks 1.1 / 1.2: hl_orders (client order id, submit, resolve), the fake venue's cloid / orderStatus /
expiry / fault support, and the start-up SDK feature check. Offline (tests/fakes/fake_hl.py stubs the SDK).
"""
import threading

import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, notes, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_pool import FakeDB, FakePool

import hl_orders as ho
import hl_rate
import hosted_trading_loop as htl

WALLET = '0x' + '%040x' % 7
IOC = {'limit': {'tif': 'Ioc'}}
SL = {'trigger': {'isMarket': True, 'triggerPx': 0.45, 'tpsl': 'sl'}}
CLOID = ho.make_cloid(ho.Leg.ENTRY, 41, 1)


class Clock:
    def __init__(self, venue):
        self.venue, self.t, self.slept = venue, venue.now_ms / 1000.0, []

    def __call__(self):
        return self.t

    def advance(self, s):
        self.t += s
        self.venue.now_ms = int(round(self.t * 1000))

    def sleep(self, s):
        self.slept.append(s)
        self.advance(s)


@pytest.fixture
def clock(venue):
    return Clock(venue)


def make_exchange():
    return fake_hl.Exchange(fake_hl.Account.from_key('k'), account_address=WALLET)


def info():
    return fake_hl.Info()


def submit(ex, clock, cloid=CLOID, sz=100.0, order_type=IOC, reduce_only=False, is_buy=True):
    return ho.submit(ex, 'ADA', is_buy, sz, 0.5, order_type, reduce_only, cloid, clock=clock)


def resolve(clock, cloid=CLOID, expires_at_ms=None):
    return ho.resolve(info(), WALLET, cloid, expires_at_ms, clock=clock, sleep=clock.sleep)


# ---------------------------------------------------------------- cloid
def test_cloid_layout_is_exact_and_reversible():
    raw = ho.make_cloid(ho.Leg.CLOSE, 0x01020304, 0x0a0b0c0d0e0f)
    assert raw == '0x' + ho.SERVICE_TAG.hex() + '01' + '04' + '01020304' + '0a0b0c0d0e0f'
    assert len(raw) == 34 and len(ho.SERVICE_TAG) == 4
    assert ho.parse_cloid(raw) == ho.CloidParts(ho.Leg.CLOSE, 0x01020304, 0x0a0b0c0d0e0f)
    assert ho.parse_cloid(raw.upper().replace('0X', '0x')) == ho.parse_cloid(raw)
    for leg in ho.Leg:
        for pid, seq in ((0, 0), (1, 3), (2 ** 32 - 1, 2 ** 48 - 1)):
            assert ho.parse_cloid(ho.make_cloid(leg, pid, seq)) == ho.CloidParts(leg, pid, seq)


@pytest.mark.parametrize('pid,seq', [(-1, 1), (2 ** 32, 1), (1, -1), (1, 2 ** 48)])
def test_cloid_refuses_values_that_do_not_fit(pid, seq):
    with pytest.raises(ValueError):
        ho.make_cloid(ho.Leg.SL, pid, seq)


@pytest.mark.parametrize('raw', [None, '', 'abc', 17, '0x' + '00' * 16, CLOID[:-2], CLOID + '00',
                                 CLOID[:10] + '02' + CLOID[12:], CLOID[:12] + '09' + CLOID[14:],
                                 '0x' + 'zz' * 16])
def test_a_null_or_foreign_cloid_is_never_ours(venue, clock, raw):
    assert ho.parse_cloid(raw) is None
    r = resolve(clock, raw, expires_at_ms=0)
    assert r.state is ho.State.UNKNOWN and venue.names('info') == []


def test_epoch_ms_sequences_never_repeat_across_threads():
    got = []
    threads = [threading.Thread(target=lambda: got.extend(ho.next_sequence(lambda: 1000.0) for _ in range(200)))
               for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert len(set(got)) == 1600 and min(got) >= 1_000_000


# ---------------------------------------------------------------- submit
def test_round_trip_cloid_through_order_status(venue, clock):
    venue.set_position(WALLET, 'ADA', 0)
    res = submit(make_exchange(), clock)
    assert res.outcome is ho.Outcome.FILLED and res.filled_sz == 100.0 and res.avg_px == 0.5
    assert res.cloid == CLOID and res.expires_at_ms == venue.now_ms + 15000
    r = resolve(clock, expires_at_ms=res.expires_at_ms)
    assert (r.state, r.status, r.oid, r.filled_sz, r.avg_px) == (ho.State.KNOWN, 'filled', res.oid, 100.0, 0.5)
    assert venue.order_calls()[0][2:4] == (True, 100.0)


def test_a_resting_stop_resolves_to_its_oid(venue, clock):
    res = submit(make_exchange(), clock, order_type=SL, reduce_only=True, is_buy=False)
    assert res.outcome is ho.Outcome.RESTING
    r = resolve(clock, expires_at_ms=res.expires_at_ms)
    assert (r.state, r.status, r.oid, r.filled_sz) == (ho.State.KNOWN, 'open', res.oid, 0.0)


def test_unreadable_200_is_unknown_and_sent_once(venue, clock):
    venue.fault('unreadable')
    res = submit(make_exchange(), clock)
    assert res.outcome is ho.Outcome.UNKNOWN and len(venue.order_calls()) == 1
    assert venue.szi(WALLET, 'ADA') == 100.0


@pytest.mark.parametrize('fault,outcome', [('429', ho.Outcome.REJECTED), ('accepted_then_raised', ho.Outcome.UNKNOWN),
                                           ('never_landed', ho.Outcome.UNKNOWN), ('landed_late', ho.Outcome.UNKNOWN)])
def test_faults_classify(venue, clock, fault, outcome):
    venue.fault(fault)
    res = submit(make_exchange(), clock)
    assert res.outcome is outcome and len(venue.order_calls()) == 1 and res.expires_at_ms


@pytest.mark.parametrize('reply,outcome', [
    ({'status': 'err', 'response': 'Order has expired'}, ho.Outcome.REJECTED),
    (fake_hl.err_status('Insufficient margin'), ho.Outcome.REJECTED),
    (fake_hl.ok_status('waitingForTrigger'), ho.Outcome.UNKNOWN),
    (fake_hl.ok_status({'filled': {}}), ho.Outcome.UNKNOWN),
    ({'status': 'ok'}, ho.Outcome.UNKNOWN), ({}, ho.Outcome.UNKNOWN), (None, ho.Outcome.UNKNOWN), ('x', ho.Outcome.UNKNOWN),
])
def test_reply_shapes_classify(venue, clock, reply, outcome):
    venue.script('order', lambda *a: reply)
    assert submit(make_exchange(), clock).outcome is outcome


class ClientError(Exception):
    def __init__(self, status_code):
        self.status_code = status_code


class ServerError(ClientError):
    pass


@pytest.mark.parametrize('exc,outcome', [
    (ClientError(400), ho.Outcome.REJECTED), (ClientError(422), ho.Outcome.REJECTED),
    (ClientError(408), ho.Outcome.UNKNOWN), (ClientError(499), ho.Outcome.UNKNOWN),
    (ServerError(502), ho.Outcome.UNKNOWN), (TimeoutError('read'), ho.Outcome.UNKNOWN),
])
def test_exceptions_classify(venue, clock, exc, outcome):
    venue.script('order', lambda *a: exc)
    assert submit(make_exchange(), clock).outcome is outcome


@pytest.mark.parametrize('script', [None, fake_hl.err_status('no'), TimeoutError('read'), KeyboardInterrupt()])
def test_expiry_is_set_for_the_call_and_reset_after_it(venue, clock, script):
    ex = make_exchange()
    seen = []

    def watch(*a):
        seen.append(ex.expires_after)
        return NotImplemented if script is None else script

    venue.script('order', watch)
    if isinstance(script, KeyboardInterrupt):
        with pytest.raises(KeyboardInterrupt):
            submit(ex, clock)
    else:
        submit(ex, clock)
    assert seen == [venue.now_ms + 15000] and ex.expires_after is None


def test_one_exchange_sends_one_order_at_a_time_also_through_a_wrapper(venue, clock):
    ex = make_exchange()
    meter = htl._FillMeter(ex)
    assert ho.exchange_lock(meter) is ho.exchange_lock(ex)
    assert ho.exchange_lock(make_exchange()) is not ho.exchange_lock(ex)
    inside, release, seen = threading.Event(), threading.Event(), []

    def slow(*a):
        seen.append(ex.expires_after)
        inside.set()
        release.wait(5)
        return NotImplemented

    venue.script('order', slow)
    first = threading.Thread(target=submit, args=(ex, clock))
    second = threading.Thread(target=submit, args=(meter, clock, ho.make_cloid(ho.Leg.SL, 41, 1)))
    first.start()
    assert inside.wait(5)
    second.start()
    second.join(0.2)
    assert second.is_alive() and len(seen) == 1
    release.set()
    first.join(5)
    second.join(5)
    assert len(seen) == 2 and None not in seen and ex.expires_after is None


def test_an_order_arriving_after_its_expiry_is_refused(venue, clock):
    venue.fault('landed_late')
    res = submit(make_exchange(), clock)
    clock.advance(16)
    venue.land_late()
    assert venue.szi(WALLET, 'ADA') == 0.0
    venue.fault('landed_late')
    res = submit(make_exchange(), clock, cloid=ho.make_cloid(ho.Leg.ENTRY, 41, 2))
    clock.advance(14)
    venue.land_late()
    assert venue.szi(WALLET, 'ADA') == 100.0 and res.outcome is ho.Outcome.UNKNOWN


def test_cancel_by_cloid_uses_the_lock_and_cancels(venue, clock):
    ex = make_exchange()
    submit(ex, clock, order_type=SL, reduce_only=True, is_buy=False)
    ho.cancel_by_cloid(ex, 'ADA', CLOID)
    assert venue.orders(WALLET) == []
    r = resolve(clock, expires_at_ms=clock.venue.now_ms)
    assert (r.state, r.status) == (ho.State.KNOWN, 'canceled')


# ---------------------------------------------------------------- resolve
def test_absent_needs_two_unknown_oid_answers_after_expiry_plus_5(venue, clock):
    exp = venue.now_ms + 15000
    r = resolve(clock, expires_at_ms=exp)
    assert r.state is ho.State.UNKNOWN and r.unknown_oid and clock.slept == []
    clock.advance(20.0)                                            # exactly expiry + 5 s: not later than it
    r = resolve(clock, expires_at_ms=exp)
    assert r.state is ho.State.UNKNOWN and clock.slept == []
    clock.advance(0.001)
    n = len(venue.names('info'))
    r = resolve(clock, expires_at_ms=exp)
    assert r.state is ho.State.ABSENT and venue.names('info')[n:] == ['query_order_by_cloid'] * 2
    assert clock.slept and clock.slept[0] >= 1.0


def test_no_expiry_is_never_absent(venue, clock):
    clock.advance(3600)
    r = resolve(clock, expires_at_ms=None)
    assert r.state is ho.State.UNKNOWN and r.unknown_oid


def test_an_order_that_appears_between_the_two_answers_is_known(venue, clock):
    res = submit(make_exchange(), clock, order_type=SL, reduce_only=True, is_buy=False)
    venue.script('query_order_by_cloid', lambda *a: {'status': 'unknownOid'}, times=1)
    clock.advance(30)
    r = resolve(clock, expires_at_ms=res.expires_at_ms)
    assert r.state is ho.State.KNOWN and r.oid == res.oid


@pytest.mark.parametrize('reply', [TimeoutError('read'), ClientError(429), None, {}, [], 'unknownOid',
                                   {'error': 'Could not parse JSON: x'}, {'status': 'order'},
                                   {'status': 'order', 'order': {'status': 'open', 'order': {}}}])
@pytest.mark.parametrize('which', [1, 2])
def test_a_failed_or_malformed_read_is_unknown_never_absent(venue, clock, reply, which):
    calls = []

    def script(*a):
        calls.append(1)
        return reply if len(calls) == which else NotImplemented

    venue.script('query_order_by_cloid', script)
    r = resolve(clock, expires_at_ms=venue.now_ms - 60000)
    assert r.state is ho.State.UNKNOWN and not r.unknown_oid


@pytest.mark.parametrize('cloid', [None, ho.make_cloid(ho.Leg.ENTRY, 99, 1), '0x' + '00' * 16])
def test_an_answer_naming_another_cloid_is_unknown(venue, clock, cloid):
    res = submit(make_exchange(), clock)
    venue.cloid_orders[CLOID]['cloid'] = cloid
    assert resolve(clock, expires_at_ms=res.expires_at_ms).state is ho.State.UNKNOWN


def test_an_answer_without_a_cloid_field_is_ours(venue, clock):
    res = submit(make_exchange(), clock)
    del venue.cloid_orders[CLOID]['cloid']
    assert resolve(clock, expires_at_ms=res.expires_at_ms).state is ho.State.KNOWN


def test_partial_fill_is_summed_by_oid_only(venue, clock):
    venue.ioc_fill_cap = 40.0
    res = submit(make_exchange(), clock)
    venue.add_fill(WALLET, 'ADA', 'B', 999, 0.7, 'Open Long', venue.now_ms, oid=5)     # someone else's
    venue.add_fill(WALLET, 'ADA', 'B', 10, 0.6, 'Open Long', venue.now_ms, oid=res.oid)
    r = resolve(clock, expires_at_ms=res.expires_at_ms)
    assert res.filled_sz == 40.0 and r.filled_sz == 50.0 and r.avg_px == pytest.approx(0.52)


@pytest.mark.parametrize('reply', [TimeoutError('read'), None, {}, [{'oid': 1}], ['x']])
def test_unreadable_fills_are_unknown_but_keep_the_oid(venue, clock, reply):
    res = submit(make_exchange(), clock)
    venue.script('user_fills_by_time', lambda *a: reply)
    r = resolve(clock, expires_at_ms=res.expires_at_ms)
    assert (r.state, r.oid, r.status, r.filled_sz) == (ho.State.UNKNOWN, res.oid, 'filled', None)


def test_an_order_that_says_it_filled_with_no_fills_yet_is_unknown(venue, clock):
    res = submit(make_exchange(), clock)
    venue.script('user_fills_by_time', lambda *a: [])
    assert resolve(clock, expires_at_ms=res.expires_at_ms).state is ho.State.UNKNOWN
    venue.cloid_orders[CLOID].update(status='canceled', sz='60.0')
    assert resolve(clock, expires_at_ms=res.expires_at_ms).state is ho.State.UNKNOWN


def test_fills_past_one_page_are_followed(venue, clock):
    res = submit(make_exchange(), clock)
    rows = venue.acct(WALLET)['fills']
    ours = rows.pop()
    for i in range(2000):
        venue.add_fill(WALLET, 'ADA', 'B', 1, 0.5, 'Open Long', venue.now_ms + i, oid=5)
    rows.append(dict(ours, time=venue.now_ms + 5000))
    r = resolve(clock, expires_at_ms=res.expires_at_ms)
    assert r.state is ho.State.KNOWN and r.filled_sz == 100.0
    assert venue.names('info').count('user_fills_by_time') == 2


def test_resolve_is_metered(venue, clock):
    res = submit(make_exchange(), clock)
    assert hl_rate.window()[2] == {'trading': hl_rate.W_ACTION}
    resolve(clock, expires_at_ms=res.expires_at_ms)
    assert hl_rate.window()[2] == {'trading': 1 + 2 + 20}


# ---------------------------------------------------------------- start-up SDK check (1.1)
@pytest.fixture
def db():
    return FakeDB()


def pending_delivery(db, encrypt):
    db.add_user(7, encrypt=encrypt)
    s = db.add_signal('sig-1')
    return db.add_delivery(7, s['id'])


def test_the_current_sdk_surface_has_every_feature():
    assert ho.missing_sdk_features(fake_hl.Info, fake_hl.Exchange) == []


@pytest.mark.parametrize('owner,name,label', [
    (fake_hl.Exchange, 'cancel_by_cloid', 'Exchange.cancel_by_cloid'),
    (fake_hl.Exchange, 'set_expires_after', 'Exchange.set_expires_after'),
    (fake_hl.Info, 'query_order_by_cloid', 'Info.query_order_by_cloid'),
    (fake_hl.Info, 'query_order_by_oid', 'Info.query_order_by_oid'),
])
def test_a_missing_method_is_named(monkeypatch, owner, name, label):
    monkeypatch.delattr(owner, name)
    assert ho.missing_sdk_features(fake_hl.Info, fake_hl.Exchange) == [label]


def test_a_missing_parameter_is_named():
    missing = ho.missing_sdk_features(fake_hl.Info, fake_hl.ExchangeNoMeta)
    assert missing == ['Exchange(meta=)', 'Exchange(spot_meta=)', 'Exchange(timeout=)']


async def test_a_missing_sdk_method_blocks_entries_and_alarms(venue, db, creds, notes, monkeypatch):
    monkeypatch.delattr(fake_hl.Exchange, 'cancel_by_cloid')
    delivery = pending_delivery(db, creds)
    loop = htl.HostedTradingLoop(FakePool(db))
    ran = []

    async def close_jobs():
        ran.append(1)
        return 0

    monkeypatch.setattr(loop, 'process_close_jobs', close_jobs)
    await loop.poll_and_execute()
    await loop.poll_and_execute()
    assert venue.order_calls() == [] and ran == [1, 1]
    assert db.deliveries[delivery['id']]['acknowledged'] is False
    assert [(t, lvl) for t, lvl, _ in notes] == [('HL_SDK_FEATURE_MISSING (HL)', 'error')]
    [row] = db.errors('HL_SDK_FEATURE_MISSING')
    assert 'Exchange.cancel_by_cloid' in row['error_message']


async def test_a_complete_sdk_enters_as_before(venue, db, creds, notes):
    pending_delivery(db, creds)
    loop = htl.HostedTradingLoop(FakePool(db))
    await loop.poll_and_execute()
    assert venue.order_calls() and db.errors('HL_SDK_FEATURE_MISSING') == []
