"""
Parity 1.3: the entry is one shot. SDK calls run off the event loop; flat read, price check, start limit and submit are
one thread job (_entry_shot); only a rejection is sent again, each time under the next client order id; an unknown
outcome is never re-sent and is settled by orderStatus and user_state.
"""
import ast
import asyncio
import inspect
import itertools
import textwrap
import threading
import time

import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_pool import FakeDB, FakePool
from tests.test_entry_kill_recovery import (MODES, SIDES, WALLET, _cached, _clean, end_state_problems, iocs,  # noqa: F401
                                            is_ioc, make_signal, make_user, matrix, report, rows, ioc_script)

import follower_guard
import hl_orders
import hosted_trading_loop as htl
import order_utils


@pytest.fixture
def db():
    return FakeDB()


@pytest.fixture
def quick_expiry(monkeypatch):
    """Every look at the wall clock is 3 s later, so an order's expiry passes within a few polls."""
    clock = itertools.count(time.time(), 3.0)
    monkeypatch.setattr(order_utils, '_wall', lambda: next(clock))
    monkeypatch.setattr(order_utils, '_thread_sleep', lambda s: None)


def entry(db, venue, creds):
    user, signal = make_user(db, creds), make_signal(db)
    return htl.HostedTradingLoop(FakePool(db)), user, signal


def marker(db):
    return [(r['status'], r['entry_order_id']) for r in rows(db)]


def sent_cloids(venue):
    return [hl_orders.parse_cloid(c) for c, r in venue.cloid_orders.items() if r['coin'] == 'ADA']


def triggers(venue):
    return [a for a in venue.order_calls() if 'trigger' in a[5]]


# ---------------------------------------------------------------- off the event loop
async def test_a_stalled_read_leaves_the_event_loop_running(db, venue, creds, notes):
    loop, user, signal = entry(db, venue, creds)
    venue.script('user_state', lambda *a: time.sleep(0.6) or NotImplemented, times=1)
    ticks = []

    async def heartbeat():
        while True:
            ticks.append(time.monotonic())
            await asyncio.sleep(0.02)
    beat = asyncio.ensure_future(heartbeat())
    assert await loop.execute_trade(user, signal) is True
    beat.cancel()
    assert max(b - a for a, b in zip(ticks, ticks[1:])) < 0.4


def test_the_shot_is_one_plain_function_in_order():
    assert not inspect.iscoroutinefunction(htl.HostedTradingLoop._entry_shot)
    src = textwrap.dedent(inspect.getsource(htl.HostedTradingLoop._entry_shot))
    assert not [n for n in ast.walk(ast.parse(src)) if isinstance(n, (ast.Await, ast.AsyncWith, ast.AsyncFor))]
    at = [src.index(s) for s in ('info.user_state(', 'info.all_mids()', 'ENTRY_PRICE_PAST_LEVEL',
                                 'ENTRY_START_MAX_S', 'hl_orders.submit(')]
    assert at == sorted(at)


async def test_a_position_that_appears_while_the_job_is_queued_sends_no_ioc(db, venue, creds, notes, monkeypatch):
    loop, user, signal = entry(db, venue, creds)
    real = loop._call

    def call(fn, *args, **kwargs):
        if fn == loop._entry_shot:
            venue.set_position(WALLET, 'ADA', 10.0, 0.5)       # after every await of the coroutine, before the job
        return real(fn, *args, **kwargs)
    monkeypatch.setattr(loop, '_call', call)
    assert await loop.execute_trade(user, signal) is False
    assert iocs(venue) == [] and marker(db) == [('closed_manual', 'not-entered')]


async def test_cancelling_the_entry_leaves_the_row_to_the_recovery_lane(db, venue, creds, notes):
    loop, user, signal = entry(db, venue, creds)
    inside, release = threading.Event(), threading.Event()

    def slow(*args):
        inside.set()
        release.wait(5)
        return NotImplemented
    ioc_script(venue, slow)
    task = asyncio.ensure_future(loop.execute_trade(user, signal))
    while not inside.is_set():
        await asyncio.sleep(0.01)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    release.set()
    for _ in range(100):
        if venue.szi(WALLET, 'ADA'):
            break
        await asyncio.sleep(0.01)
    assert marker(db) == [('needs_recovery', 'pending-entry')] and len(iocs(venue)) == 1
    assert not loop._entry_lock.locked() and not follower_guard.is_inflight(user['id'])


# ---------------------------------------------------------------- unknown outcomes are settled, never re-sent
@pytest.mark.parametrize('kind', ['accepted_then_raised', 'unreadable'])
async def test_an_unknown_entry_that_filled_is_one_order_and_a_full_bracket(kind, db, venue, creds, notes,
                                                                            fast_sleep):
    """'unreadable' (200, not JSON) was a double-entry path: it read as a rejection and was sent again."""
    loop, user, signal = entry(db, venue, creds)
    ioc_script(venue, lambda *a: venue.fault(kind) or NotImplemented)
    assert await loop.execute_trade(user, signal) is True
    assert len(iocs(venue)) == 1 and end_state_problems(db, venue, 'BUY') == []


async def test_an_entry_that_lands_late_is_bracketed(db, venue, creds, notes, fast_sleep):
    loop, user, signal = entry(db, venue, creds)
    ioc_script(venue, lambda *a: venue.fault('landed_late') or NotImplemented)
    venue.script('query_order_by_cloid', lambda *a: venue.land_late() and NotImplemented or NotImplemented, times=1)
    assert await loop.execute_trade(user, signal) is True
    assert len(iocs(venue)) == 1 and end_state_problems(db, venue, 'BUY') == []


async def test_an_entry_that_never_landed_is_not_entered(db, venue, creds, notes, fast_sleep, quick_expiry):
    loop, user, signal = entry(db, venue, creds)
    ioc_script(venue, lambda *a: venue.fault('never_landed') or NotImplemented)
    assert await loop.execute_trade(user, signal) is False
    assert len(iocs(venue)) == 1 and triggers(venue) == []
    assert marker(db) == [('closed_manual', 'not-entered')]
    assert db.deliveries[signal['delivery_id']]['acknowledged'] is True          # a missed trade
    assert db.errors('ENTRY_ORDER_NOT_LANDED') and not db.errors('ENTRY_UNCONFIRMED')


@pytest.mark.parametrize('status', ['iocCancelRejected', 'marginCanceled'])
async def test_an_entry_hl_cancelled_unfilled_leaves_a_customer_position_alone(status, db, venue, creds, notes,
                                                                               fast_sleep):
    loop, user, signal = entry(db, venue, creds)

    def cancelled(account, coin, is_buy, sz, px, ot, ro):
        cloid = venue._sending[0]
        venue._record(venue.next_oid(), account, coin, is_buy, sz, sz, px, status, cloid)
        venue.set_position(account, coin, 70.0, 0.5)             # the customer's own buy in the same second
        return TimeoutError('read')
    ioc_script(venue, cancelled)
    assert await loop.execute_trade(user, signal) is False
    assert triggers(venue) == [] and venue.szi(WALLET, 'ADA') == 70.0
    assert marker(db) == [('closed_manual', 'not-entered')]


async def test_an_entry_still_unknown_after_its_expiry_goes_to_recovery(db, venue, creds, notes, fast_sleep,
                                                                        quick_expiry):
    loop, user, signal = entry(db, venue, creds)
    ioc_script(venue, lambda *a: venue.fault('never_landed') or NotImplemented)
    venue.script('query_order_by_cloid', lambda *a: ConnectionError('down'))
    assert await loop.execute_trade(user, signal) is False
    assert len(iocs(venue)) == 1 and triggers(venue) == []
    assert marker(db) == [('needs_recovery', 'unknown-after-exception')] and db.errors('ENTRY_UNCONFIRMED')


@pytest.mark.parametrize('exc', [fake_hl.ClientError(408), fake_hl.ClientError(499), ConnectionError('reset'),
                                 TimeoutError('read')])
async def test_an_ambiguous_exception_is_never_re_sent(exc, db, venue, creds, notes, fast_sleep):
    loop, user, signal = entry(db, venue, creds)
    venue.script('order', lambda *a: exc, times=1)
    assert await loop.execute_trade(user, signal) is False
    assert len(venue.order_calls()) == 1


# ---------------------------------------------------------------- only a rejection is sent again
@pytest.mark.parametrize('status', [429, 400])
async def test_a_definitive_4xx_is_sent_again_under_the_next_cloid(status, db, venue, creds, notes, fast_sleep):
    loop, user, signal = entry(db, venue, creds)
    seen = []

    def once(*args):
        seen.append(hl_orders.parse_cloid(venue._sending[0]))
        return fake_hl.ClientError(status) if len(seen) == 1 else NotImplemented
    ioc_script(venue, once)
    assert await loop.execute_trade(user, signal) is True
    assert [(c.leg, c.sequence) for c in seen] == [(hl_orders.Leg.ENTRY, 1), (hl_orders.Leg.ENTRY, 2)]
    assert seen[0].position_id == rows(db)[0]['id'] and end_state_problems(db, venue, 'BUY') == ['2 entry IOCs']


async def test_three_rejections_enter_nothing(db, venue, creds, notes, fast_sleep):
    loop, user, signal = entry(db, venue, creds)
    ioc_script(venue, lambda *a: fake_hl.err_status('rejected'))
    assert await loop.execute_trade(user, signal) is False
    assert len(iocs(venue)) == 3 and marker(db) == [('closed_manual', 'not-entered')]
    assert db.errors('ENTRY_ORDER_FAILED') and any('Entry Order Failed' in t for t, _, _ in notes)


async def test_a_slow_unexpected_status_email_never_delays_the_bracket(db, venue, creds, monkeypatch, fast_sleep):
    """CA-B8-5."""
    release = asyncio.Event()

    async def hangs(title, details, level='warning'):
        await release.wait()
        return True
    monkeypatch.setattr(order_utils, 'notify_admin', hangs)

    def weird(*args):
        venue._default_order(*args)
        return fake_hl.ok_status('waitingForFill')
    loop, user, signal = entry(db, venue, creds)
    ioc_script(venue, weird)
    assert await asyncio.wait_for(loop.execute_trade(user, signal), 5) is True
    release.set()
    assert end_state_problems(db, venue, 'BUY') == [] and db.errors('HL_UNEXPECTED_STATUS')


# ---------------------------------------------------------------- the kill matrix with a fault at every order
def fault_on(leg, kind):
    def scenario(venue):
        done = []

        def order(a, c, b, sz, px, ot, ro):
            this = 'ioc' if is_ioc(ot, ro) else ot['trigger']['tpsl'] if 'trigger' in ot else 'close'
            if this == leg and not done:
                done.append(1)
                venue.fault(kind)
            return NotImplemented
        venue.script('order', order)
    return scenario


@pytest.mark.parametrize('kind', ['never_landed', 'accepted_then_raised', 'unreadable', '429'])
@pytest.mark.parametrize('leg', ['ioc', 'sl', 'tp'])
async def test_kill_matrix_with_a_faulted_order(leg, kind, creds, notes, fast_sleep, quick_expiry, monkeypatch):
    async def later(*a):          # the superseded-cancel is a background task: it has its own tests
        return None
    monkeypatch.setattr(order_utils, '_cancel_after_expiry', later)
    enc = _cached(creds)
    bad = []
    for mode in MODES:
        monkeypatch.setenv('GUARDIAN_MODE', mode)
        for side in SIDES[:1]:
            bad += (await matrix(enc, mode, side, fault_on(leg, kind)))[0]
    if (leg, kind) == ('ioc', '429'):     # a rejected IOC and its retry: two sends, one entry
        bad = [b.replace("'2 entry IOCs', ", '').replace("['2 entry IOCs']", '[]') for b in bad]
        bad = [b for b in bad if not b.endswith(': []')]
    report(bad)
