"""
Wave 2, "our share": a CLOSE that sold our whole share cancels our SL in the same attempt, and a 'filled' entry order
whose fills do not add up is an incomplete read, never a smaller row.
"""
import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.test_master_close import (arm, clog, close_orders, db, loop, ro_guard,  # noqa: F401
                                     wallet)

import close_guard as cg
import position_monitor as pm


def resting(venue):
    return {o['oid'] for o in venue.orders(wallet(7))}


def their_stop(venue, sz=50.0):
    return venue.add_order(wallet(7), 'ADA', 'A', sz, 0.40, 'Stop Market')


# ---------------------------------------------------------------- the CLOSE job
async def test_close_of_our_whole_share_cancels_our_sl_in_the_same_attempt(loop, db, venue, creds, clog):
    row, sl, _, _ = arm(db, venue, creds, venue_qty=150.0)                     # 50 of them are the customer's
    theirs = their_stop(venue)
    await loop.process_close_jobs()                                            # ONE cycle
    assert resting(venue) == {theirs}                                          # ours gone, theirs untouched
    assert db.job(row['id'])['status'] == 'done' and venue.szi(wallet(7), 'ADA') == 50.0
    assert sum(a[3] for a in close_orders(venue)) == 100.0
    assert db.positions[row['id']]['close_fill_qty'] == 100.0
    assert clog.events(cg.EV_RESIDUAL_NOT_OURS) and not clog.events(cg.EV_RESIDUAL)


async def test_a_failed_sl_cancel_after_a_full_share_close_never_sells_again(loop, db, venue, creds, clog):
    row, sl, _, _ = arm(db, venue, creds, venue_qty=150.0)
    venue.script('cancel', lambda a, c, oid: fake_hl.err_status('Rate limited') if oid == sl else NotImplemented)
    for _ in range(3):
        await loop.process_close_jobs()
    assert sum(a[3] for a in close_orders(venue)) == 100.0 and venue.szi(wallet(7), 'ADA') == 50.0
    assert db.job(row['id'])['status'] == 'done' and db.positions[row['id']]['close_fill_qty'] == 100.0
    assert int(clog.events(cg.EV_LEG_LEFT)[0]['oid']) == sl and not clog.events(cg.EV_JOB_FAILED)


async def test_a_proven_full_share_fill_cancels_the_sl_when_the_reread_fails(loop, db, venue, creds):
    row, sl, _, _ = arm(db, venue, creds, venue_qty=150.0)

    def state_down_after_the_close(a, c, b, sz, px, ot, ro):
        venue.script('user_state', lambda *x: ConnectionError('down'))
        return NotImplemented
    venue.script('order', state_down_after_the_close)
    await loop.process_close_jobs()
    assert sl not in resting(venue) and db.job(row['id'])['status'] == 'done'


async def test_the_sl_stays_while_part_of_our_share_is_open(loop, db, venue, creds):
    row, sl, _, _ = arm(db, venue, creds, venue_qty=150.0)
    sent = []

    def one_short(a, c, b, sz, px, ot, ro):
        if sent:
            return fake_hl.err_status('could not immediately match')
        sent.append(sz)
        venue.set_position(a, c, 51.0, 0.5)
        return fake_hl.ok_status({'filled': {'totalSz': '99.0', 'avgPx': str(px), 'oid': 4242}})
    venue.script('order', one_short)
    await loop.process_close_jobs()
    assert sl in resting(venue) and db.job(row['id'])['status'] == 'pending'


async def test_the_sl_stays_when_the_fill_size_is_only_inferred(loop, db, venue, creds, monkeypatch):
    """The position fell by our share, but no order of ours reported it: the customer may have sold."""
    row, sl, _, _ = arm(db, venue, creds, venue_qty=150.0)

    async def no_size(meter, info, w, coin, is_buy, qty):
        venue.set_position(w, coin, 50.0, 0.5)
        meter.unknown, meter.sent = True, 1
    monkeypatch.setattr(loop, '_close_share', no_size)
    await loop.process_close_jobs()
    assert sl in resting(venue) and db.job(row['id'])['status'] == 'pending'


# ---------------------------------------------------------------- our entry's size (position_monitor.our_quantity)
def quantity_of(venue, status, remaining, *fills, row_qty=1000.0):
    """our_quantity of a row whose entry order 500 (origSz 1000) HL reports as `status` with `remaining` unfilled."""
    w = wallet(7)
    venue._record(500, w, 'ADA', True, 1000.0, remaining, 0.5, status, None)
    for sz in fills:
        venue.add_fill(w, 'ADA', 'B', sz, 0.5, 'Open Long', venue.now_ms, 500, 0.0)
    row = {'quantity': row_qty, 'entry_order_id': '500', 'side': 'BUY'}
    return pm.our_quantity(fake_hl.Info(), w, 'ADA', row, venue.acct(w)['fills'])


@pytest.mark.parametrize('remaining,fills', [
    (0.0, (600.0,)),             # HL: all 1000 filled; only 600 of the fills are readable
    (0.0, (600.0, 399.0)),       # one lot short
    (400.0, (300.0,)),           # HL: 600 filled; only 300 readable
])
def test_a_filled_entry_with_too_few_readable_fills_is_unreadable(remaining, fills, venue):
    with pytest.raises(ValueError):
        quantity_of(venue, 'filled', remaining, *fills)


@pytest.mark.parametrize('status,remaining,fills,want', [
    ('filled', 400.0, (600.0,), 600.0),          # a partial IOC: nothing of the remainder rests
    ('canceled', 400.0, (600.0,), 600.0),
    ('iocCancelRejected', 400.0, (600.0,), 600.0),
    ('filled', 0.0, (600.0, 399.7), 999.7),      # within half a lot
    ('filled', 0.0, (600.0, 400.0), 1000.0),
])
def test_a_really_partial_entry_keeps_its_real_size(status, remaining, fills, want, venue):
    assert quantity_of(venue, status, remaining, *fills) == pytest.approx(want)
