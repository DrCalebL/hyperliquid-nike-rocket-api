"""A user_state entry nobody can read may be the customer's position: it is never 'flat' (security review, wave 2)."""
import pytest

from tests.fakes import fake_hl  # noqa: F401  (installs the fake SDK before the modules load)

import hosted_trading_loop as htl
import bracket_guard as bg
import position_guardian as pg

GARBLED = [None, 'x', {}, {'position': None}, {'position': {}}, {'position': {'szi': '4000'}},
           {'position': {'coin': 'ADA'}}, {'position': {'coin': 'ADA', 'szi': None}},
           {'position': {'coin': 'ADA', 'szi': 'n/a'}}, {'position': {'coin': 'ADA', 'szi': 'nan'}}]
GOOD = {'position': {'coin': 'BNB', 'szi': '1.5', 'entryPx': '600'}}


def state(*entries):
    return {'assetPositions': list(entries), 'marginSummary': {'accountValue': '1000'}}


@pytest.mark.parametrize('entry', GARBLED)
def test_a_garbled_entry_is_never_flat(entry):
    for s in (state(entry), state(GOOD, entry)):
        with pytest.raises(ValueError):
            htl.coin_szi(s, 'ADA')
        assert pg.HLPositionGuardian._pos(s, 'ADA') is bg.UNKNOWN
        named = isinstance(entry, dict) and isinstance(entry.get('position'), dict) and 'coin' in entry['position']
        # a named coin with an unreadable size: only that coin is unknown (wave 2 F4); no coin: the whole reply
        assert pg.HLPositionGuardian._book_recognised([], s) is named
        if named:
            assert 'ADA' in pg.HLPositionGuardian._live_coins(s)


@pytest.mark.parametrize('entry', GARBLED)
def test_the_entry_shot_sends_nothing_on_a_garbled_entry(entry, mocker):
    info, submit = mocker.Mock(), mocker.patch.object(htl.hl_orders, 'submit')
    info.user_state.return_value = state(entry)
    loop = htl.HostedTradingLoop.__new__(htl.HostedTradingLoop)
    code, why = loop._entry_shot(info, None, '0x1', 'ADA', True, 100, 0.4, 0.6, None, 0)
    assert code == 'ENTRY_RECHECK_SKIPPED' and isinstance(why, htl.ReadFailed)
    submit.assert_not_called()


def test_readable_replies_still_read():
    assert htl.coin_szi(state(), 'ADA') == 0.0
    assert htl.coin_szi(state(GOOD), 'ADA') == 0.0
    assert htl.coin_szi(state(GOOD), 'BNB') == 1.5
    assert pg.HLPositionGuardian._live_coins(state(GOOD, {'position': {'coin': 'ADA', 'szi': '0.0'}})) == {'BNB'}
