"""
Wave 3 T6: one open ADA trade and one open BNB hold may stand side by side. The other kind's one row (its position, no
bigger than ours, and its recorded order ids) does not block an entry; anything else still does.
"""
import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_hold import HoldDB, add_bnb
from tests.fakes.fake_pool import FakePool
from tests.test_entry_kill_recovery import WALLET, _clean, iocs, make_signal, make_user  # noqa: F401

import hosted_trading_loop as htl

UID = 7


@pytest.fixture
def db():
    return HoldDB()


def open_hold(db, venue, creds, qty=2.0, entry='not-used', **kw):
    """An open BNB hold row of user 7 with its resting stop."""
    make_user(db, creds)
    add_bnb(venue, 600.0)
    venue.set_position(WALLET, 'BNB', qty, 600.0)
    sl = venue.add_order(WALLET, 'BNB', 'A', qty, 540.0, 'Stop Market')
    fields = dict(user_id=UID, symbol='BNB/USDT', hl_coin='BNB', side='BUY', quantity=qty, kind='hold',
                  entry_order_id=entry, sl_order_id=str(sl), target_sl=540.0, target_tp=None, status='open')
    fields.update(kw)
    return db.add_position(**fields), sl


async def enter(db, venue, creds):
    loop = htl.HostedTradingLoop(FakePool(db))
    return await loop.execute_trade(make_user(db, creds), make_signal(db))


def bnb_untouched(venue, sl):
    assert venue.szi(WALLET, 'BNB') > 0 or not sl
    assert sl in [o['oid'] for o in venue.orders(WALLET, 'BNB')]


async def test_ada_enters_beside_an_open_hold(db, venue, creds, notes, fast_sleep):
    _, sl = open_hold(db, venue, creds)
    assert await enter(db, venue, creds) is True
    assert venue.szi(WALLET, 'ADA') > 0 and venue.szi(WALLET, 'BNB') == 2.0
    assert [o['oid'] for o in venue.orders(WALLET, 'BNB')] == [sl]


@pytest.mark.parametrize('case', ['manual_on_top', 'opposite_side', 'foreign_order', 'two_hold_rows',
                                  'hold_recovering', 'partly_sold_row', 'wrong_coin', 'manual_ada',
                                  'small_other_coin'])
async def test_anything_but_our_own_hold_still_blocks(case, db, venue, creds, notes, fast_sleep):
    row, sl = open_hold(db, venue, creds)
    if case == 'manual_on_top':
        venue.set_position(WALLET, 'BNB', 2.5, 600.0)
    elif case == 'opposite_side':
        venue.set_position(WALLET, 'BNB', -2.0, 600.0)
    elif case == 'foreign_order':
        venue.add_order(WALLET, 'BNB', 'A', 1.0, 700.0, 'Take Profit Limit')
    elif case == 'two_hold_rows':
        db.add_position(**{k: v for k, v in row.items() if k != 'id'})
    elif case == 'hold_recovering':
        row['status'] = 'needs_recovery'
    elif case == 'partly_sold_row':
        row['close_fill_qty'] = 1.0
    elif case == 'wrong_coin':
        row.update(hl_coin='BTC', symbol='BTC/USDT')        # only BNB may stand beside an ADA entry
        venue.set_position(WALLET, 'BNB', 0.0)
        venue.set_position(WALLET, 'BTC', 2.0, 60000.0)
        venue.external_cancel(WALLET, sl)
    elif case == 'small_other_coin':
        venue.set_position(WALLET, 'BTC', 0.001, 60000.0)
    else:
        venue.set_position(WALLET, 'ADA', 5.0, 0.5)
    assert await enter(db, venue, creds) is False
    assert iocs(venue) == []


async def test_a_bnb_buy_between_the_dedup_and_the_shot_sends_no_ioc(db, venue, creds, notes, fast_sleep):
    open_hold(db, venue, creds)
    venue.script('update_leverage', lambda *a: venue.set_position(WALLET, 'BNB', 3.0, 600.0) or NotImplemented)
    assert await enter(db, venue, creds) is False
    assert iocs(venue) == []


async def test_a_failed_slot_read_releases_the_delivery(db, venue, creds, notes, fast_sleep):
    open_hold(db, venue, creds)
    db.fail_next.append(('hle:other_slot', OSError('db gone')))
    assert await enter(db, venue, creds) is False
    assert iocs(venue) == [] and not any(d['acknowledged'] for d in db.deliveries.values())
