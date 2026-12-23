"""
The pinned hyperliquid-python-sdk has what hl_orders relies on (parity spec 1.1). Outside the gate: it needs the real
package (C:/Users/loopy/venvs/hl-sdk) and skips itself without it, or when the offline stubs are already installed.
No network: every request is replaced at Session.post / API.post.

    C:/Users/loopy/venvs/hl-sdk/Scripts/python.exe -m pytest -q -p no:cacheprovider tests/test_sdk_contract.py
"""
import os
import re
import sys
from importlib import metadata

import pytest

try:
    _VERSION = metadata.version('hyperliquid-python-sdk')
except metadata.PackageNotFoundError:
    _VERSION = None
if _VERSION is None or getattr(sys.modules.get('hyperliquid'), '__fake__', False):
    pytest.skip('needs the real hyperliquid-python-sdk in a process without the stubs', allow_module_level=True)

from eth_account import Account
from hyperliquid.exchange import Exchange
from hyperliquid.info import Info
from hyperliquid.utils.error import ClientError, ServerError

import hl_orders as ho

META = {'universe': [{'name': 'ADA', 'szDecimals': 0}]}
SPOT_META = {'universe': [], 'tokens': []}
CLOID = ho.make_cloid(ho.Leg.SL, 12, 3)
SL = {'trigger': {'isMarket': True, 'triggerPx': 0.45, 'tpsl': 'sl'}}


class Response:
    def __init__(self, status_code, text):
        self.status_code, self.text, self.headers = status_code, text, {}

    def json(self):
        import json
        return json.loads(self.text)


def make_exchange():
    return Exchange(Account.from_key('0x' + '1' * 64), 'http://127.0.0.1:1', meta=META, spot_meta=SPOT_META,
                    timeout=10)


def answer(exchange, status_code, text, sent=None):
    def post(url, json=None, timeout=None):
        if sent is not None:
            sent.append((url, json, timeout))
        return Response(status_code, text)

    exchange.session.post = post


def submit(exchange):
    return ho.submit(exchange, 'ADA', False, 100.0, 0.45, SL, True, CLOID, clock=lambda: 1000.0)


def test_requirements_pin_the_installed_version():
    path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'requirements.txt')
    with open(path, encoding='utf-8') as f:
        pins = re.findall(r'^hyperliquid-python-sdk(.*)$', f.read(), re.M)
    assert [p.strip() for p in pins] == ['==' + _VERSION] and _VERSION == '0.24.1'


def test_the_real_sdk_has_every_feature():
    assert ho.missing_sdk_features(Info, Exchange) == []


def test_the_spot_state_read_of_unified_accounts():
    info, sent = Info('http://127.0.0.1:1', skip_ws=True, meta=META, spot_meta=SPOT_META, timeout=10), []
    answer(info, 200, '{"balances":[]}', sent)
    assert info.spot_user_state('0x' + '1' * 40) == {'balances': []}
    [(url, payload, timeout)] = sent
    assert url.endswith('/info') and timeout == 10
    assert payload == {'type': 'spotClearinghouseState', 'user': '0x' + '1' * 40}


def test_an_order_carries_its_cloid_and_expiry_then_the_expiry_is_reset():
    ex, sent = make_exchange(), []
    answer(ex, 200, '{"status":"ok","response":{"type":"order","data":{"statuses":[{"resting":{"oid":7}}]}}}', sent)
    res = submit(ex)
    assert (res.outcome, res.oid) == (ho.Outcome.RESTING, 7)
    [(url, payload, timeout)] = sent
    assert url.endswith('/exchange') and timeout == 10
    assert payload['action']['orders'][0]['c'] == CLOID and payload['expiresAfter'] == 1_000_000 + 15000
    assert ex.expires_after is None


@pytest.mark.parametrize('status_code,text,outcome', [
    (200, '<html>oops</html>', ho.Outcome.UNKNOWN),
    (429, '{"code": null, "msg": "slow down"}', ho.Outcome.REJECTED),
    (429, 'null', ho.Outcome.REJECTED),
    (502, 'bad gateway', ho.Outcome.UNKNOWN),
])
def test_real_replies_and_errors_classify(status_code, text, outcome):
    ex, sent = make_exchange(), []
    answer(ex, status_code, text, sent)
    assert submit(ex).outcome is outcome and len(sent) == 1 and ex.expires_after is None


def test_the_sdk_error_classes_are_the_ones_classified():
    assert ho._definitive(ClientError(429, None, 'x', {})) and not ho._definitive(ServerError(500, 'x'))


def test_order_status_by_cloid_and_oid_and_cancel_by_cloid_wire_shapes():
    ex, sent = make_exchange(), []
    answer(ex, 200, '{"status":"ok"}', sent)
    info_sent = []
    ex.info.post = lambda path, payload=None: info_sent.append((path, payload)) or {'status': 'unknownOid'}
    res = ho.resolve(ex.info, '0xabc', CLOID, None)
    assert res.unknown_oid and info_sent == [('/info', {'type': 'orderStatus', 'user': '0xabc', 'oid': CLOID})]
    ex.info.query_order_by_oid('0xabc', 7)
    assert info_sent[-1][1]['oid'] == 7
    ho.cancel_by_cloid(ex, 'ADA', CLOID)
    assert sent[-1][1]['action'] == {'type': 'cancelByCloid', 'cancels': [{'asset': 0, 'cloid': CLOID}]}
