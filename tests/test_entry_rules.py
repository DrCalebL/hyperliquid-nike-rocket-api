"""
Parity 1.6: entry rules. ADA only; ENTRY_USER_ALLOWLIST (blank = nobody); the key-life rule; a read failure before any
order releases the delivery (retried inside its 15 minutes); leverage is raised to fit the free margin and must be
confirmed; only accepted account modes; entries pace themselves under the HL weight limit.
"""
from datetime import timedelta

import pytest

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_pool import FakeDB, FakePool
from tests.test_entry_kill_recovery import WALLET, iocs, make_signal, make_user, rows

import follower_guard
import hl_rate
import hosted_trading_loop as htl


@pytest.fixture
def db():
    return FakeDB()


@pytest.fixture
def clock(monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(htl, '_mono', lambda: now[0])
    return now


def setup(db, venue, creds, **signal_changes):
    user, signal = make_user(db, creds), make_signal(db)
    signal.update(signal_changes)
    return htl.HostedTradingLoop(FakePool(db)), user, signal


def delivery(db, signal):
    return db.deliveries[signal['delivery_id']]


def untouched(db, venue, signal):
    return venue.order_calls() == [] and rows(db) == [] and delivery(db, signal)['acknowledged'] is False


# ---------------------------------------------------------------- refused before the claim
@pytest.mark.parametrize('symbol', ['BNB/USDT', 'BTC/USDT'])
async def test_only_ada_is_entered(symbol, db, venue, creds, notes, fast_sleep):
    loop, user, signal = setup(db, venue, creds, symbol=symbol)
    for _ in range(3):
        assert await loop.execute_trade(user, signal) is False
    assert untouched(db, venue, signal)
    assert len(db.errors('ENTRY_SYMBOL_REFUSED')) == 1 and len(notes) == 1          # no alarm spam


@pytest.mark.parametrize('allowlist', [None, '', '  ', '8', 'someone@example.com'])
async def test_a_user_not_on_the_allowlist_is_not_entered(allowlist, db, venue, creds, notes, fast_sleep,
                                                          monkeypatch):
    loop, user, signal = setup(db, venue, creds)
    if allowlist is None:
        monkeypatch.delenv('ENTRY_USER_ALLOWLIST')
    else:
        monkeypatch.setenv('ENTRY_USER_ALLOWLIST', allowlist)
    for _ in range(3):
        assert await loop.execute_trade(user, signal) is False
    assert untouched(db, venue, signal) and notes == []
    monkeypatch.setenv('ENTRY_USER_ALLOWLIST', str(user['id']))
    assert await loop.execute_trade(user, signal) is True


async def test_an_allowlisted_email_is_entered(db, venue, creds, notes, fast_sleep, monkeypatch):
    loop, user, signal = setup(db, venue, creds)
    monkeypatch.setenv('ENTRY_USER_ALLOWLIST', ' %s ,99' % user['email'].upper())
    assert await loop.execute_trade(user, signal) is True


@pytest.mark.parametrize('days, entered', [(7.9, False), (-1, False), (8.1, True), (None, True)])
async def test_key_life(days, entered, db, venue, creds, notes, fast_sleep):
    loop, user, signal = setup(db, venue, creds)
    user['api_wallet_expires_at'] = None if days is None else db.now() + timedelta(days=days)
    assert await loop.execute_trade(user, signal) is entered
    if not entered:
        assert untouched(db, venue, signal) and db.errors('ENTRY_KEY_EXPIRING')


async def test_the_poll_passes_the_key_expiry_and_skips_refused_users(db, venue, creds, notes, fast_sleep):
    db.add_user(7, encrypt=creds, api_wallet_expires_at=db.now() + timedelta(days=2))
    signal = make_signal(db)
    db.add_position(user_id=7, status='needs_recovery', symbol='ADA/USDT')
    await htl.HostedTradingLoop(FakePool(db)).poll_and_execute()
    assert venue.order_calls() == [] and delivery(db, signal)['acknowledged'] is False
    assert db.errors('ENTRY_KEY_EXPIRING') and not db.errors('ENTRY_WAITING_FOR_ROW')


# ---------------------------------------------------------------- a read failure releases the delivery
def failing(venue, name, times=1, result=None):
    venue.script(name, lambda *a: result if result is not None else TimeoutError('read timed out'), times=times)


READS = {
    'positions': lambda v: failing(v, 'user_state'),
    'orders': lambda v: failing(v, 'open_orders'),
    'account_mode': lambda v: failing(v, 'query_user_abstraction_state'),
    'mids': lambda v: failing(v, 'all_mids'),
    'zero_mid': lambda v: failing(v, 'all_mids', result={'ADA': '0'}),
    'leverage_error': lambda v: failing(v, 'update_leverage', result={'status': 'err', 'response': 'no'}),
    'leverage_raises': lambda v: failing(v, 'update_leverage'),
    'no_margin_fields': lambda v: failing(v, 'user_state', result={'assetPositions': [],
                                                                   'marginSummary': {'accountValue': '10000'}}),
}


@pytest.mark.parametrize('read', sorted(READS))
async def test_a_failed_read_is_retried_on_the_next_poll_and_entered_once(read, db, venue, creds, notes, fast_sleep):
    loop, user, signal = setup(db, venue, creds)
    READS[read](venue)
    if read == 'no_margin_fields':                 # the dedup read is good, the equity read lacks the margin fields
        flat = {'assetPositions': [], 'marginSummary': {'accountValue': '10000'}}
        venue._scripts.clear()
        venue.script('query_user_abstraction_state',
                     lambda *a: venue.script('user_state', lambda *x: flat, times=1) or 'disabled', times=1)
    assert await loop.execute_trade(user, signal) is False
    assert venue.order_calls() == [] and delivery(db, signal)['acknowledged'] is False
    assert await loop.execute_trade(user, signal) is True
    assert len(iocs(venue)) == 1 and delivery(db, signal)['acknowledged'] is True


async def test_a_read_that_keeps_failing_alarms_once_and_backs_off(db, venue, creds, notes, fast_sleep, clock):
    loop, user, signal = setup(db, venue, creds)
    venue.script('query_user_abstraction_state', lambda *a: TimeoutError('read timed out'))

    def reads():
        return venue.names('info').count('query_user_abstraction_state')
    for _ in range(3):
        assert await loop.execute_trade(user, signal) is False
    assert reads() == 2                                      # once more at once, then not before the back-off
    clock[0] += htl.ENTRY_RETRY_BACKOFF_S
    assert await loop.execute_trade(user, signal) is False and reads() == 3
    assert len(db.errors('ENTRY_MODE_UNREADABLE')) == 1 and len(notes) == 1
    assert delivery(db, signal)['acknowledged'] is False


async def test_a_failed_read_never_releases_after_an_order_was_sent(db, venue, creds, notes, fast_sleep):
    loop, user, signal = setup(db, venue, creds)
    venue.script('order', lambda a, c, b, sz, px, ot, ro: venue.script('all_mids', lambda: TimeoutError('t')) or
                 fake_hl.err_status('rejected'), times=1)
    assert await loop.execute_trade(user, signal) is False
    assert delivery(db, signal)['acknowledged'] is True


@pytest.mark.parametrize('case', ['position', 'order', 'zero_equity'])
async def test_a_real_answer_stays_terminal(case, db, venue, creds, notes, fast_sleep):
    loop, user, signal = setup(db, venue, creds)
    if case == 'position':
        venue.set_position(WALLET, 'ADA', 5.0, 0.5)
    elif case == 'order':
        venue.add_order(WALLET, 'ADA', 'A', 100, 0.45)
    else:
        venue.acct(WALLET)['equity'] = 0.0
    assert await loop.execute_trade(user, signal) is False
    assert venue.order_calls() == [] and delivery(db, signal)['acknowledged'] is True


# ---------------------------------------------------------------- leverage
def levers(venue):
    return [a[1] for t, n, a in venue.calls if n == 'update_leverage']


async def test_leverage_is_raised_to_fit_the_free_margin(db, venue, creds, notes, fast_sleep):
    loop, user, signal = setup(db, venue, creds, stop_loss=0.497, leverage=2)      # stop 0.6%: notional 3.33x equity
    venue.meta['universe'][0]['maxLeverage'] = 10
    assert await loop.execute_trade(user, signal) is True
    assert levers(venue) == [4] and rows(db)[0]['leverage'] == 4
    assert abs(iocs(venue)[0][3] - 66666) <= 1                                      # never shrunk


async def test_the_signal_leverage_stands_when_the_margin_fits(db, venue, creds, notes, fast_sleep):
    loop, user, signal = setup(db, venue, creds)
    assert await loop.execute_trade(user, signal) is True and levers(venue) == [5]


async def test_used_margin_counts_against_the_free_margin(db, venue, creds, notes, fast_sleep):
    loop, user, signal = setup(db, venue, creds, leverage=1)                       # notional 2000
    venue.script('user_state', lambda *a: {'assetPositions': [], 'withdrawable': '9000', 'marginSummary': {
        'accountValue': '10000', 'totalMarginUsed': '9400'}})
    assert await loop.execute_trade(user, signal) is True and levers(venue) == [4]   # free = 0.95 * 600


async def test_a_trade_that_does_not_fit_at_the_cap_is_refused(db, venue, creds, notes, fast_sleep):
    loop, user, signal = setup(db, venue, creds, stop_loss=0.4993, leverage=2)     # needs 14x
    venue.meta['universe'][0]['maxLeverage'] = 10
    assert await loop.execute_trade(user, signal) is False
    assert venue.order_calls() == [] and levers(venue) == []
    assert db.errors('ENTRY_MARGIN_TOO_SMALL') and len(notes) == 1
    assert delivery(db, signal)['acknowledged'] is True


# ---------------------------------------------------------------- account mode
@pytest.mark.parametrize('mode', ['unifiedAccount', 'portfolioMargin', 'default', 'dexAbstraction', 'brandNew'])
async def test_an_unaccepted_account_mode_is_refused(mode, db, venue, creds, notes, fast_sleep):
    loop, user, signal = setup(db, venue, creds)
    venue.script('query_user_abstraction_state', lambda *a: mode)
    assert await loop.execute_trade(user, signal) is False
    assert venue.order_calls() == [] and delivery(db, signal)['acknowledged'] is True
    assert db.errors('ENTRY_ACCOUNT_MODE_REFUSED') and len(notes) == 1


@pytest.mark.parametrize('mode, accepted', [('disabled', None), ('default', 'disabled,default')])
async def test_an_accepted_account_mode_is_entered(mode, accepted, db, venue, creds, notes, fast_sleep, monkeypatch):
    loop, user, signal = setup(db, venue, creds)
    if accepted:
        monkeypatch.setenv('HL_ACCOUNT_MODES_ACCEPTED', accepted)
    venue.script('query_user_abstraction_state', lambda *a: mode)
    assert await loop.execute_trade(user, signal) is True


# ---------------------------------------------------------------- pacing
async def test_sixty_users_never_pass_the_weight_limit(db, venue, creds, notes, fast_sleep, monkeypatch):
    now = [5000.0]
    monkeypatch.setattr(hl_rate, '_clock', lambda: now[0])
    signal = db.add_signal('sig-1')
    for uid in range(100, 160):
        db.add_user(uid, encrypt=creds)
        db.add_delivery(uid, signal['id'])
    loop = htl.HostedTradingLoop(FakePool(db))
    await loop.poll_and_execute()
    def entries():
        return sum(1 for a in venue.order_calls() if 'limit' in a[5] and not a[6])
    entered = entries()
    assert 10 <= entered < 60 and hl_rate.window()[0] <= 1200
    assert sum(not d['acknowledged'] for d in db.deliveries.values()) == 60 - entered and notes == []
    now[0] += 61
    await loop.poll_and_execute()
    assert entries() > entered and hl_rate.window()[0] <= 1200


# ---------------------------------------------------------------- a wallet or key changed since the poll read it
NEW_WALLET = '0x' + 'cd' * 20


@pytest.mark.parametrize('change', ['wallet', 'key'])
async def test_stale_credentials_are_never_traded_on(change, db, venue, creds, notes, fast_sleep):
    loop, user, signal = setup(db, venue, creds)           # `user` = what the poll read
    if change == 'wallet':
        db.users[7]['hl_wallet_address'] = NEW_WALLET
    else:
        db.users[7]['hl_private_key_encrypted'] = creds('0x' + 'ab' * 32)
    venue.calls.clear()                                    # the loop's own metadata reads
    assert await loop.execute_trade(user, signal) is False
    assert venue.names('info') == [] and venue.names('exchange') == []
    assert rows(db) == [] and delivery(db, signal)['acknowledged'] is False
    assert db.errors('ENTRY_CREDENTIALS_CHANGED')
    assert await loop.execute_trade(make_user(db, creds), signal) is True          # the next poll: all afresh
    assert [a[0] for a in venue.order_calls()][0] == db.users[7]['hl_wallet_address']


async def test_unreadable_credentials_release_the_delivery(db, venue, creds, notes, fast_sleep):
    loop, user, signal = setup(db, venue, creds)
    db.fail_next.append(('hle:creds', RuntimeError('database down')))
    assert await loop.execute_trade(user, signal) is False
    assert venue.order_calls() == [] and delivery(db, signal)['acknowledged'] is False
    assert db.errors('ENTRY_CREDENTIALS_UNREADABLE')
    assert await loop.execute_trade(user, signal) is True and len(iocs(venue)) == 1


async def test_the_credentials_are_read_again_under_the_in_flight_token(db, venue, creds, notes, fast_sleep):
    loop, user, signal = setup(db, venue, creds)
    seen = []
    db.hook = lambda when, kind, sql: seen.append(follower_guard.is_inflight(7)) if 'hle:creds' in sql else None
    assert await loop.execute_trade(user, signal) is True
    assert seen and all(seen)
    order = [s for _, s, _ in db.log]
    assert next(i for i, s in enumerate(order) if 'hle:creds' in s) < next(
        i for i, s in enumerate(order) if 'hle:pre_row' in s)
