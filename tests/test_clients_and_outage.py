"""
Parity 1.5: clients, start-up, outages. Start-up is retried for ever with one alarm an hour; clients are cached by
(encrypted key, wallet); no entry without the coin's metadata; a database outage backs off and mails once; a missing
or undecryptable key is a CredentialError (a timeout or a 429 is not).
"""
import asyncio
import sys
import types

import pytest
from cryptography.fernet import Fernet

from tests.fakes import fake_hl
from tests.fakes.fake_hl import creds, fast_sleep, notes, venue  # noqa: F401  (pytest fixtures)
from tests.fakes.fake_pool import FakeDB, FakePool
from tests.test_entry_kill_recovery import make_signal, make_user

import hosted_trading_loop as htl
import position_guardian as pg


@pytest.fixture
def db():
    return FakeDB()


class Stop(BaseException):
    pass


# ---------------------------------------------------------------- start-up
async def test_start_up_retries_until_hyperliquid_answers(db, venue, notes, fast_sleep, monkeypatch):
    ran = []

    async def run(self):
        ran.append(self)
    monkeypatch.setattr(htl.HostedTradingLoop, 'run', run)
    venue.script('spot_meta', lambda *a: ConnectionError('HL down'), times=3)
    await htl.start_hosted_trading(FakePool(db))
    assert len(ran) == 1
    assert fast_sleep == [35, 10, 20, 40]
    assert [t for t, _, _ in notes] == ['HL_START_FAILED (HL)']      # one an hour, not one per attempt


async def test_start_up_delay_is_capped_and_the_alarm_repeats_hourly(db, venue, notes, monkeypatch):
    now, slept = [0.0], []

    async def sleep(delay, result=None):
        slept.append(delay)
        now[0] += delay
        if now[0] > 2 * 3600 + 200:
            raise Stop()
    monkeypatch.setattr(asyncio, 'sleep', sleep)
    monkeypatch.setattr(htl, '_mono', lambda: now[0])
    venue.script('spot_meta', lambda *a: ConnectionError('HL down'))
    with pytest.raises(Stop):
        await htl.start_hosted_trading(FakePool(db))
    assert max(slept) == 300 and slept[1:7] == [10, 20, 40, 80, 160, 300]
    assert len(notes) == 3


def test_the_balance_checker_starts_while_hyperliquid_is_down(db, venue, monkeypatch):
    """main.py builds it on the start-up path: it must not stop the loop and monitor from being scheduled."""
    monkeypatch.setitem(sys.modules, 'asyncpg', sys.modules.get('asyncpg') or types.ModuleType('asyncpg'))
    import balance_checker
    venue.script('spot_meta', lambda *a: ConnectionError('HL down'))
    balance_checker.BalanceChecker(FakePool(db))


# ---------------------------------------------------------------- clients
def test_a_renewed_key_or_wallet_is_used_on_the_next_call(db, venue, creds):
    user = make_user(db, creds)
    loop = htl.HostedTradingLoop(FakePool(db))
    _, first, _ = loop.get_or_create_exchange(user)
    assert loop.get_or_create_exchange(user)[1] is first
    _, renewed, _ = loop.get_or_create_exchange(dict(user, hl_private_key_encrypted=creds('0x' + 'ab' * 32)))
    assert renewed is not first and renewed.wallet.key == '0x' + 'ab' * 32
    _, moved, wallet = loop.get_or_create_exchange(dict(user, hl_wallet_address='0x' + 'cd' * 20))
    assert moved is not renewed and wallet == '0x' + 'cd' * 20 and moved.account == wallet


def test_credential_errors_are_their_own_kind(db, venue, creds, monkeypatch):
    user = make_user(db, creds)
    loop = htl.HostedTradingLoop(FakePool(db))
    for bad in (dict(user, hl_private_key_encrypted=None),
                dict(user, hl_private_key_encrypted=Fernet(Fernet.generate_key()).encrypt(b'k').decode())):
        with pytest.raises(htl.CredentialError):
            loop.get_or_create_exchange(bad)

    def too_many(*a, **kw):
        raise fake_hl.ClientError(429, None, 'rate limited')
    with monkeypatch.context() as m:
        m.setattr(htl, 'Exchange', too_many)
        with pytest.raises(fake_hl.ClientError):
            loop.get_or_create_exchange(user)
    monkeypatch.delenv('CREDENTIALS_ENCRYPTION_KEY')           # a server fault, not the customer's key
    with pytest.raises(Exception) as err:
        loop.get_or_create_exchange(user)
    assert not isinstance(err.value, htl.CredentialError)


async def test_a_renewed_key_lifts_the_guardians_one_hour_block(db, venue, creds, notes):
    g = pg.HLPositionGuardian(FakePool(db))
    old = {'user_id': 7, 'api_key': 'nk_u', 'email': 'u7', 'hl_private_key_encrypted': creds('0x' + '1' * 64),
           'hl_wallet_address': '0x' + '7' * 40, 'api_wallet_expires_at': None}
    assert await g._can_trade(old, 'ADA')
    first = await g._exchange(old, 'ADA', lane=True)
    assert await g._exchange(old, 'ADA', lane=True) is first
    await g._note_mutation_error(old, 'ADA', 'User or API Wallet does not exist')
    assert not await g._can_trade(old, 'ADA')
    new = dict(old, hl_private_key_encrypted=creds('0x' + '2' * 64))
    assert await g._can_trade(new, 'ADA')
    assert (await g._exchange(new, 'ADA', lane=True)).wallet.key == '0x' + '2' * 64
    moved = dict(new, hl_wallet_address='0x' + '8' * 40)
    assert (await g._exchange(moved, 'ADA', lane=True)).account == '0x' + '8' * 40
    g._pool.shutdown(wait=False)


# ---------------------------------------------------------------- metadata
async def test_no_metadata_no_order(db, venue, creds, notes, fast_sleep):
    venue.meta = {'universe': []}
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop.execute_trade(make_user(db, creds), make_signal(db)) is False
    assert venue.order_calls() == [] and db.errors('ENTRY_NO_METADATA')


async def test_a_coin_without_sz_decimals_is_not_entered(db, venue, creds, notes, fast_sleep):
    venue.meta = {'universe': [{'name': 'ADA', 'maxLeverage': 10}]}
    loop = htl.HostedTradingLoop(FakePool(db))
    assert await loop.execute_trade(make_user(db, creds), make_signal(db)) is False
    assert venue.order_calls() == []


async def test_metadata_is_reloaded_when_missing_and_hourly(db, venue, creds, monkeypatch):
    now = [0.0]
    monkeypatch.setattr(htl, '_meta_clock', lambda: now[0])
    full, venue.meta = venue.meta, {'universe': []}
    loop = htl.HostedTradingLoop(FakePool(db))
    venue.meta = full
    assert (await loop._entry_meta('ADA'))['szDecimals'] == 0        # missing: loaded again
    venue.meta = {'universe': [{'name': 'ADA', 'szDecimals': 1, 'maxLeverage': 10}]}
    now[0] = htl.META_RELOAD_S - 1
    assert (await loop._entry_meta('ADA'))['szDecimals'] == 0
    now[0] = htl.META_RELOAD_S
    assert (await loop._entry_meta('ADA'))['szDecimals'] == 1


# ---------------------------------------------------------------- database outage
async def test_a_thirty_minute_database_outage_backs_off_and_mails_once(db, venue, notes, monkeypatch):
    loop = htl.HostedTradingLoop(FakePool(db))
    now, slept, mails = [0.0], [], []

    async def down():
        if now[0] < 1800:
            raise ConnectionRefusedError('database down')

    async def sleep(delay, result=None):
        slept.append(delay)
        now[0] += delay
        if now[0] > 2200:
            raise Stop()

    async def mail(*a, **kw):
        mails.append(a)
    monkeypatch.setattr(loop, 'poll_and_execute', down)
    monkeypatch.setattr(htl, 'notify_database_error', mail, raising=False)
    monkeypatch.setattr(htl, 'notify_critical_error', mail)
    monkeypatch.setattr(htl, '_mono', lambda: now[0])
    monkeypatch.setattr(asyncio, 'sleep', sleep)
    with pytest.raises(Stop):
        await loop.run()
    assert len(mails) == 1
    assert slept[:6] == [10, 20, 40, 80, 160, 300] and max(slept) == 300
    assert slept[-1] == htl.POLL_INTERVAL_SECONDS          # recovered: the normal interval again
