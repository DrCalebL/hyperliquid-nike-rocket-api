"""
HL follower guardian, parity wave 2 (spec 2026-12-22 full parity, section 4) and three wave 1 review findings.
"""
import asyncio
import threading
from datetime import timedelta

import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.test_position_guardian import WALLET, _Stop, bracket, db, g, mutations, open_row, run_pass  # noqa: F401

import follower_guard
import hl_orders
import order_utils
import position_guardian as pg


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    follower_guard._inflight.clear()
    monkeypatch.setattr(order_utils, '_thread_sleep', lambda s: None)
    yield
    follower_guard._inflight.clear()


def critical(notes, code):
    return [t for t, lvl, _ in notes if t == code + ' (HL)' and lvl == 'error']


def sells(venue):
    return [a for a in venue.order_calls() if 'limit' in a[5]]


def stop_orders(venue):
    return [a for a in venue.order_calls() if 'trigger' in a[5] and a[5]['trigger']['tpsl'] == 'sl']


def add_job(db, row, status='pending', last_error='TP cancel failed', age_s=0):
    db.close_jobs = {row['id']: {'position_id': row['id'], 'user_id': row['user_id'], 'status': status,
                                 'last_error': last_error, 'pending_cloid': None,
                                 'updated_at': db.now() - timedelta(seconds=age_s)}}


def before_the_sale(g, monkeypatch, fn):
    """Run `fn` once the Exchange is built: after the guardian's last busy check, before it sells."""
    real, done = g._exchange, []

    async def wrapped(*a, **k):
        ex = await real(*a, **k)
        if not done:
            done.append(fn())
        return ex
    monkeypatch.setattr(g, '_exchange', wrapped)


def fills_down(venue):
    venue.script('user_fills_by_time', lambda *a: ConnectionError('down'))


# ---------------------------------------------------------------- A1: shadow, fills unreadable
async def test_shadow_raises_a_critical_alarm_when_the_fills_are_unreadable_and_no_stop_covers(g, db, venue, notes):
    sl, tp = bracket(venue)
    venue.external_cancel(WALLET, sl)
    open_row(g, db, sl_order_id=str(sl), tp_order_id=str(tp))
    venue.set_position(WALLET, 'ADA', 4000.0, 0.5)
    fills_down(venue)
    await run_pass(g, dry=True)
    await run_pass(g, dry=True)
    assert mutations(venue) == []
    assert db.errors('GUARDIAN_WOULD_PLACE_SL')
    assert len(critical(notes, 'GUARDIAN_SHADOW_SL_MISSING')) == 1
