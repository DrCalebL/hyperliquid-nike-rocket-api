"""
position_monitor for wave 3 (plan T2 and T9): TIME / LEADER only from the CLOSE job's own fills, the pre-row time of
the newest delivery, and the BNB hold's own exit labels, sit-outs and reviews.
"""
import pytest

from tests.fakes import fake_hl                       # installs the SDK stubs first
from tests.fakes.fake_hl import creds, fast_sleep, venue  # noqa: F401  (fixtures)
from tests.test_position_monitor import (UID, check, db, entry_fill, exit_fill, make, notes,  # noqa: F401
                                         position, utc_of)


# ================================================================ T2: the label needs the CLOSE job's own fill
@pytest.mark.parametrize('hint', ['TIME', 'LEADER'])
async def test_a_sale_that_was_not_the_close_jobs_is_never_labelled(make, db, venue, hint):
    row = position(db, venue, exit_hint=hint, close_fill_qty=100.0, close_job_fill_qty=None)   # a guardian sale
    entry_fill(venue)
    exit_fill(venue)
    await check(make(), db, row)
    assert [t['exit_type'] for t in db.trades] == ['SL']


@pytest.mark.parametrize('hint', ['TIME', 'LEADER'])
async def test_the_close_jobs_fill_labels_the_exit(make, db, venue, hint):
    row = position(db, venue, exit_hint=hint, close_fill_qty=100.0, close_job_fill_qty=100.0)
    entry_fill(venue)
    exit_fill(venue)
    await check(make(), db, row)
    assert [t['exit_type'] for t in db.trades] == [hint]


async def test_an_old_delivery_does_not_pull_the_anchor_before_the_customers_own_sale(make, db, venue):
    """A re-offer reuses the signal: the older delivery's stamp must not make an earlier sale our exit."""
    row = position(db, venue, entry_order_id='unknown')
    sig = db.add_signal('s')
    db.add_delivery(UID, sig['id'], acknowledged_at=utc_of(venue.now_ms - 5 * 3_600_000))
    db.add_delivery(UID, sig['id'], acknowledged_at=utc_of(venue.now_ms - 100_000))
    row['signal_id'] = sig['id']
    exit_fill(venue, px=0.7, ms=-4 * 3_600_000, pnl=20.0, oid=899)     # the customer's own sale, hours earlier
    entry_fill(venue, ms=-90_000)
    exit_fill(venue, ms=-80_000)
    await check(make(), db, row)
    assert [t['exit_price'] for t in db.trades] == [0.45]
