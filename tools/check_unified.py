"""
tools/check_unified.py - OWNER-RUN, READ-ONLY: what a Hyperliquid account looks like to the unified balance rule
(spec docs/superpowers/specs/2026-12-23-hl-unified-accounts-consensus.md, section 8, checks C1-C10).

Asks for the account's PUBLIC address, reads it, prints. No key, no order, nothing stored.
Testnet (needs ROCKET_TESTNET=1) unless --mainnet is given. In PowerShell, in the repo folder:

    $env:ROCKET_TESTNET = "1"
    python tools/check_unified.py
"""
import argparse
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import hl_account


def _figure(read):
    try:
        return float(read())
    except (KeyError, TypeError, ValueError, IndexError, AttributeError, StopIteration):
        return None


def report(info, address, out=print):
    """Print the account's figures; returns 'OK', 'SHARED' or 'UNREADABLE' (the real unified_balance)."""
    mode = info.query_user_abstraction_state(address)
    state = info.user_state(address)
    spot = info.spot_user_state(address)
    orders = info.frontend_open_orders(address)
    positions = [p['position'] for p in state.get('assetPositions', [])]

    def usdc_row():
        return next(b for b in spot['balances'] if b['token'] == 0)

    total = _figure(lambda: usdc_row()['total'])
    hold = _figure(lambda: usdc_row()['hold'])
    after = _figure(lambda: next(p for p in spot['tokenToAvailableAfterMaintenance'] if p[0] == 0)[1])
    used = _figure(lambda: state['marginSummary']['totalMarginUsed'])
    maint = _figure(lambda: state['crossMaintenanceMarginUsed'])
    if maint is not None:
        for p in positions:
            if (p.get('leverage') or {}).get('type') == 'isolated':
                maint += _figure(lambda: p['marginUsed']) or 0.0

    out(f"mode: {mode}")
    out(f"accountValue: {(state.get('marginSummary') or {}).get('accountValue')}")
    out(f"totalMarginUsed: {used}")
    out(f"total: {total}")
    out(f"hold: {hold}")
    out(f"after: {after}")
    out('gap_hold: ' + ('n/a' if None in (hold, used) else f'{hold - used:.2f}'))
    out('gap_maint: ' + ('n/a' if None in (total, after, maint) else f'{total - after - maint:.2f}'))
    out(f"positions: {len(positions)}")
    for p in positions:
        out(f"  {p.get('coin')} size {p.get('szi')} {(p.get('leverage') or {}).get('type')} margin "
            f"{p.get('marginUsed')} unrealised {p.get('unrealizedPnl')}")
    out(f"open orders: {len(orders)}")
    for o in orders:
        out(f"  {o.get('coin')} {o.get('side')} {o.get('sz')} at {o.get('limitPx')} {o.get('orderType')} "
            f"reduceOnly {o.get('reduceOnly')}")
    profit = sum(_figure(lambda: p['unrealizedPnl']) or 0.0 for p in positions)
    out(f"unrealised profit, summed: {profit:.2f}")
    try:
        hl_account.unified_balance(state, spot)
        verdict, why = 'OK', ''
    except hl_account.SharedMargin as e:
        verdict, why = 'SHARED', f': {e}'
    except ValueError as e:
        verdict, why = 'UNREADABLE', f': {e}'
    out(verdict + why)
    return verdict


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[1])
    parser.add_argument('--mainnet', action='store_true', help='read a live account (default: testnet)')
    args = parser.parse_args(argv)
    if not args.mainnet and os.getenv('ROCKET_TESTNET') != '1':
        print('refusing: set ROCKET_TESTNET=1 for testnet, or pass --mainnet')
        sys.exit(2)
    address = input('Public account address (0x...): ').strip()
    if not re.fullmatch(r'0x[0-9a-fA-F]{40}', address):
        print('refusing: that is not an address (0x and 40 characters)')
        sys.exit(2)
    from hyperliquid.info import Info
    from hyperliquid.utils import constants
    info = Info(constants.MAINNET_API_URL if args.mainnet else constants.TESTNET_API_URL, skip_ws=True, timeout=10)
    print('network: ' + ('mainnet' if args.mainnet else 'testnet'))
    report(info, address)
    return 0


if __name__ == '__main__':
    sys.exit(main())
