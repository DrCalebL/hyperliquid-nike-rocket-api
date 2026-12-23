"""
tools/chaos_follower.py - OWNER-RUN ONLY: Hyperliquid TESTNET chaos for the HL follower guardian
(Wave 1: spec C47, T30, AC15). Never part of the automated gate (tools/run_gates.py only compiles it).

Drives the real HostedTradingLoop.execute_trade and HLPositionGuardian (GUARDIAN_MODE=enforce, real cadence:
recovery lane every 30 s, pass every 120 s) against Hyperliquid TESTNET, with an in-memory FakePool
(tests/fakes/fake_pool.py) instead of Postgres. Each run opens one small position through execute_trade,
injects one fault, then polls the exchange every 5 s:
  a  cancel the TP                                   -> the TP is re-placed
  b  cancel the SL                                   -> the SL is re-placed
  c  cancel both                                     -> SL, then TP
  d  row SL moved beyond the mark, then SL cancelled -> the position is closed (SL_MISSING_PRICE_BEYOND)
  e  fill confirmation withheld                      -> needs_recovery row -> the recovery lane brackets it
  f  BNB hold: cancel its stop                       -> the stop is re-placed (a hold has no TP)
  g  ADA and a BNB hold open, CLOSE the BNB hold     -> BNB flat with no orders, the ADA bracket untouched
f and g enter the hold through the real poll (GUARDIAN_MODE=enforce, HOLD_ENABLED=1 in this process only); the
hold delivery's acknowledgment is back-dated so the 180 s window does not count into the repair time.
PASS per case: every run restored within 330 s (d: flat within 330 s), exchange-truth SL-absent <= 330 s,
and zero closes of a position whose SL and TP were both live.

Interlocks (I14): --i-accept-testnet-orders; ROCKET_TESTNET=1; FOLLOWER_API_URL and MASTER_API_KEY must be
unset; keys only from CHAOS_HL_TESTNET_PRIVATE_KEY (+ optional CHAOS_HL_TESTNET_ACCOUNT), never printed;
USE_TESTNET forced before any app import and asserted on both clients; socket allowlist (testnet host only);
CHAOS_MAX_NOTIONAL (default 50 USD) sizes every entry; flat preflight; temp cwd; notify_admin prints;
cleanup (cancel the coin's orders, reduce-only close) after every run and on Ctrl-C.
Outputs chaos_out/<UTC>/runs.csv, summary.json, shapes.json.

How to run it, in PowerShell: docs/runbooks/HL_HOLD.md, "Testnet chaos run". CHAOS_HL_TESTNET_ACCOUNT is the
MAIN account's public address; without it the key's own address is used, which for an API wallet is the wrong one.
"""
import argparse
import asyncio
import csv
import json
import os
import socket
import sys
import tempfile
import time
from datetime import datetime, timedelta, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TESTNET_HOSTS = ('api.hyperliquid-testnet.xyz',)
BOUND_S = 330.0
POLL_S = 5.0
SL_PCT, TP_PCT, RISK = 0.03, 0.03, 0.01
HOLD_COIN, HOLD_SL_PCT, HOLD_CASES = 'BNB', 0.10, ('f', 'g')


def refuse(msg):
    print('refusing: ' + msg)
    sys.exit(2)


def check_interlocks(args):
    if not args.i_accept_testnet_orders:
        refuse('pass --i-accept-testnet-orders (this places real TESTNET orders)')
    if os.getenv('ROCKET_TESTNET') != '1':
        refuse('set ROCKET_TESTNET=1')
    for name in ('FOLLOWER_API_URL', 'MASTER_API_KEY'):
        if os.getenv(name):
            refuse('%s is set: chaos runs must never reach production followers' % name)
    if not os.getenv('CHAOS_HL_TESTNET_PRIVATE_KEY'):
        refuse('set CHAOS_HL_TESTNET_PRIVATE_KEY (a TESTNET API-wallet key)')


def allow_only_testnet_sockets():
    real = socket.getaddrinfo

    def guarded(host, *a, **k):
        if host not in TESTNET_HOSTS:
            raise ConnectionRefusedError('chaos socket allowlist: %r is not a testnet host' % host)
        return real(host, *a, **k)
    socket.getaddrinfo = guarded


def legs_state(bg, raw, coin, row, pos, tick):
    """(sl_live, tp_live) for the row's recorded levels on the exit side. A missing level (a hold's TP) is not live."""
    if pos is None:
        return False, False
    exit_side = 'sell' if pos > 0 else 'buy'
    legs = [bg.leg_from_hl(o) for o in raw if o.get('coin') == coin]
    tol = tick * bg.TICK_TOL
    def at(leg, level):
        return level is not None and leg.level is not None and abs(leg.level - float(level)) <= tol
    sl = any(l.side == exit_side and l.kind == bg.STOP_MARKET and at(l, row.get('target_sl')) for l in legs)
    tp = any(l.side == exit_side and l.kind in bg.TP_KINDS and at(l, row.get('target_tp')) for l in legs)
    return sl, tp


def account_mode(info, wallet):
    try:
        mode = info.query_user_abstraction_state(wallet)
    except Exception:
        mode = None
    return mode if isinstance(mode, str) and mode else 'unreadable'


def account_line(wallet, mode):
    """The account the run is about to trade, for the owner to check: shortened address and account mode."""
    return 'chaos account %s...%s, account mode %s' % (wallet[:6], wallet[-4:], mode)


def capped(htl, loop, equity):
    """get_user_equity reporting `equity`, with the free margin and user_state the entry code reads beside it."""
    async def read(info, wallet, mode):
        real = await type(loop).get_user_equity(loop, info, wallet, mode)
        out = htl._Equity(equity)
        out.state, out.free = real.state, min(real.free, equity)
        return out
    return read


async def campaign(args, out_dir):
    os.environ['USE_TESTNET'] = 'true'
    os.environ['GUARDIAN_MODE'] = 'enforce'
    os.environ['ENTRY_USER_ALLOWLIST'] = '*'                       # unset = nobody is entered
    os.environ['HOLD_USER_ALLOWLIST'] = '*'
    os.environ['HOLD_ENABLED'] = '1'
    from cryptography.fernet import Fernet
    throwaway = Fernet.generate_key()
    os.environ['CREDENTIALS_ENCRYPTION_KEY'] = throwaway.decode()    # in-process only
    sys.path.insert(0, ROOT)
    import bracket_guard as bg
    import hosted_trading_loop as htl
    import order_utils
    import position_guardian as pg
    from eth_account import Account
    from tests.fakes.fake_hold import HoldDB, offer
    from tests.fakes.fake_pool import FakePool

    async def printed(title, details, level='warning'):
        print('[notify_admin %s] %s' % (level, title))
        return True
    for mod in (order_utils, htl, pg):
        mod.notify_admin = printed

    pk = os.environ['CHAOS_HL_TESTNET_PRIVATE_KEY']
    wallet = os.getenv('CHAOS_HL_TESTNET_ACCOUNT') or Account.from_key(pk).address
    db = HoldDB()
    db.add_user(1, hl_private_key_encrypted=Fernet(throwaway).encrypt(pk.encode()).decode(), hl_wallet_address=wallet)
    user = {k: db.users[1][k] for k in ('id', 'api_key', 'email', 'hl_private_key_encrypted', 'hl_wallet_address')}
    pool = FakePool(db)
    loop = htl.HostedTradingLoop(pool)
    guardian = pg.HLPositionGuardian(pool)
    if not (loop.base_url == guardian.base_url == htl.constants.TESTNET_API_URL):
        refuse('clients are not on the testnet URL')
    info, exchange, _ = loop.get_or_create_exchange(user)
    mode = account_mode(info, wallet)
    print(account_line(wallet, mode))
    if args.expect_mode and mode != args.expect_mode:
        refuse('the account mode is %s, not %s: no order was sent' % (mode, args.expect_mode))
    coin = args.coin

    coins = [coin] + ([HOLD_COIN] if set(args.cases) & set(HOLD_CASES) else [])

    def book(of=coin):
        return info.frontend_open_orders(wallet), htl.coin_szi(info.user_state(wallet), of)

    for c in coins:
        raw, szi = book(c)
        if szi != 0 or [o for o in raw if o.get('coin') == c]:
            refuse('the chaos account must be flat with no %s orders before the campaign' % c)

    async def cleanup():
        for r in db.positions.values():
            r['status'] = 'closed'                           # rowless first: the guardian stops repairing
        db.close_jobs.clear()
        for c in coins:
            await cleanup_coin(c)

    async def cleanup_coin(c):
        for _ in range(3):
            for o in [o for o in info.frontend_open_orders(wallet) if o.get('coin') == c]:
                await order_utils.cancel_order_verified(exchange, c, o['oid'], 'chaos cleanup')
            szi = htl.coin_szi(info.user_state(wallet), c)
            if szi:
                await htl.hl_close_with_verification(exchange, info, wallet, c, szi < 0, abs(szi), loop.round_price)
            await asyncio.sleep(2)
            if not htl.coin_szi(info.user_state(wallet), c) and not [
                    o for o in info.frontend_open_orders(wallet) if o.get('coin') == c]:
                return
        print('WARNING: cleanup left orders or a position on %s - check the testnet account' % c)

    shapes, results = {}, []
    tasks = [asyncio.ensure_future(guardian._lane_loop()), asyncio.ensure_future(guardian._pass_loop())]
    try:
        for case in args.cases:
            for run_no in range(1, args.runs + 1):
                if case in HOLD_CASES:
                    results.append(await hold_run(args, case, run_no, bg, htl, loop, user, db, offer, info, exchange,
                                                  wallet, coin, book, shapes))
                else:
                    results.append(await one_run(args, case, run_no, bg, htl, loop, user, db, info, exchange, wallet,
                                                 coin, book, shapes, legs_state))
                await cleanup()
                print('case %s run %d: %s' % (case, run_no, results[-1]))
    finally:
        for t in tasks:
            t.cancel()
        await cleanup()
    write_outputs(out_dir, results, shapes, mode)
    return results


async def one_run(args, case, run_no, bg, htl, loop, user, db, info, exchange, wallet, coin, book, shapes, legs_state):
    mid = float(info.all_mids()[coin])
    sl, tp = mid * (1 - SL_PCT), mid * (1 + TP_PCT)
    equity = args.max_notional * (mid - sl) / (RISK * mid)             # entry notional ~= CHAOS_MAX_NOTIONAL

    loop.get_user_equity = capped(htl, loop, equity)
    if case == 'e':
        async def withheld(*a, **k):
            return None, None
        loop._confirm_entry_fill = withheld
    sig = db.add_signal('chaos-%s-%d-%d' % (case, run_no, int(time.time())),
                        created_at=datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(hours=1))
    signal = {'delivery_id': None, 'signal_id': sig['signal_id'], 'action': 'BUY', 'symbol': coin + '/USDT',
              'entry_price': mid, 'stop_loss': sl, 'take_profit': tp, 'leverage': 3.0, 'risk_pct': RISK}
    await loop.execute_trade(user, signal)
    loop.__dict__.pop('_confirm_entry_fill', None)
    row = next((r for r in db.positions.values() if r['status'] in ('open', 'needs_recovery')), None)
    if row is None:
        return {'case': case, 'run': run_no, 'restored': False, 't_restore_s': None, 'max_sl_absent_s': None,
                'false_close': False, 'note': 'no position opened'}
    raw, _ = book()
    shapes.setdefault('frontend_open_orders', [o for o in raw if o.get('coin') == coin][:4])
    oids = {k: row.get(k) for k in ('sl_order_id', 'tp_order_id')}
    if case in ('a', 'c') and oids['tp_order_id']:
        exchange.cancel(coin, int(oids['tp_order_id']))
    if case == 'd':
        meta, ctxs = info.meta_and_asset_ctxs()
        mark = next(float(c['markPx']) for a, c in zip(meta['universe'], ctxs) if a['name'] == coin)
        row['target_sl'] = mark * 1.01                        # the recorded SL is now beyond the mark
    if case in ('b', 'c', 'd') and oids['sl_order_id']:
        exchange.cancel(coin, int(oids['sl_order_id']))
    tick = bg.hl_tick(mid, loop.asset_meta.get(coin, {}).get('szDecimals', 2))
    t0 = time.monotonic()
    last_sl_seen, max_absent, restored_at, false_close, bracketed = t0, 0.0, None, False, False
    while time.monotonic() - t0 <= BOUND_S + args.watch_s:
        await asyncio.sleep(POLL_S)
        raw, szi = book()
        now = time.monotonic()
        if szi == 0:
            if case == 'd' and restored_at is None:
                restored_at = now                            # d: closed by the guardian
            elif bracketed:
                false_close = True                           # a position with SL + TP live was closed
            break
        sl_live, tp_live = legs_state(bg, raw, coin, row, szi, tick)
        if sl_live:
            last_sl_seen = now
        max_absent = max(max_absent, now - last_sl_seen)
        bracketed = sl_live and tp_live
        if bracketed and case != 'd' and restored_at is None:
            restored_at = now                                # keep watching args.watch_s for a false close
        if restored_at is not None and now - restored_at >= args.watch_s:
            break
    restored = restored_at is not None and restored_at - t0 <= BOUND_S
    return {'case': case, 'run': run_no, 'restored': bool(restored),
            't_restore_s': round(restored_at - t0, 1) if restored_at is not None else None,
            'max_sl_absent_s': round(max_absent, 1), 'false_close': false_close, 'note': ''}


async def hold_run(args, case, run_no, bg, htl, loop, user, db, offer, info, exchange, wallet, coin, book, shapes):
    """f: cancel the hold's stop. g: CLOSE the hold beside an open ADA-side bracket."""
    result = {'case': case, 'run': run_no, 'restored': False, 't_restore_s': None, 'max_sl_absent_s': None,
              'false_close': False, 'note': ''}
    mid = float(info.all_mids()[HOLD_COIN])
    stop = loop.round_price(mid * (1 - HOLD_SL_PCT))
    loop.get_user_equity = capped(htl, loop, args.max_notional * HOLD_SL_PCT / RISK)
    mtid = '%032x' % (int(time.time()) * 100 + run_no * 10 + HOLD_CASES.index(case))
    delivery = offer(db, user['id'], mtid, int(time.time() * 1000), mid, stop, RISK, 1.0)
    await loop.poll_and_execute()
    past = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(hours=1)
    db.signals[delivery['signal_id']]['created_at'] = past
    if delivery['acknowledged_at'] is not None:
        delivery['acknowledged_at'] = past
    row = next((r for r in db.positions.values() if r.get('kind') == 'hold' and r['status'] == 'open'), None)
    if row is None:
        return dict(result, note='no hold opened')
    ada = None
    if case == 'g':
        mid_a = float(info.all_mids()[coin])
        sl, tp = mid_a * (1 - SL_PCT), mid_a * (1 + TP_PCT)
        loop.get_user_equity = capped(htl, loop, args.max_notional * SL_PCT / RISK)
        sig = db.add_signal('chaos-g-%d-%d' % (run_no, int(time.time())), created_at=past)
        await loop.execute_trade(user, {'delivery_id': None, 'signal_id': sig['signal_id'], 'action': 'BUY',
                                        'symbol': coin + '/USDT', 'entry_price': mid_a, 'stop_loss': sl,
                                        'take_profit': tp, 'leverage': 3.0, 'risk_pct': RISK})
        ada = next((r for r in db.positions.values() if r.get('hl_coin') == coin and r['status'] == 'open'), None)
        if ada is None:
            return dict(result, note='no %s position opened beside the hold' % coin)
    raw, _ = book(HOLD_COIN)
    shapes.setdefault('hold_frontend_open_orders', [o for o in raw if o.get('coin') == HOLD_COIN][:4])
    watched, watched_coin = (row, HOLD_COIN) if case == 'f' else (ada, coin)
    tick = bg.hl_tick(float(watched['entry_fill_price']), loop.asset_meta.get(watched_coin, {}).get('szDecimals', 2))
    size_before = book(watched_coin)[1]
    if case == 'f':
        if row.get('sl_order_id'):
            exchange.cancel(HOLD_COIN, int(row['sl_order_id']))
    else:
        db.add_master_close(mtid, symbol=HOLD_COIN + '/USDT', reason='leader_exit')
        db.add_job(row['id'], user['id'], mtid)
    t0 = time.monotonic()
    last_sl_seen, max_absent, restored_at, false_close = t0, 0.0, None, False
    while time.monotonic() - t0 <= BOUND_S + args.watch_s:
        if case == 'g':
            await loop.process_close_jobs()
        await asyncio.sleep(POLL_S)
        raw, szi = book(watched_coin)
        now = time.monotonic()
        sl_live, tp_live = legs_state(bg, raw, watched_coin, watched, szi or None, tick)
        if szi != size_before or (case == 'g' and not tp_live):
            false_close = True                               # the watched trade was sold or lost a leg
        if sl_live:
            last_sl_seen = now
        max_absent = max(max_absent, now - last_sl_seen)
        if case == 'f':
            done = sl_live
        else:
            bnb_raw, bnb_szi = book(HOLD_COIN)
            done = bnb_szi == 0 and not [o for o in bnb_raw if o.get('coin') == HOLD_COIN]
        if done and restored_at is None:
            restored_at = now
        if restored_at is not None and now - restored_at >= args.watch_s:
            break
    restored = restored_at is not None and restored_at - t0 <= BOUND_S
    return dict(result, restored=bool(restored), false_close=false_close, max_sl_absent_s=round(max_absent, 1),
                t_restore_s=round(restored_at - t0, 1) if restored_at is not None else None)


def write_outputs(out_dir, results, shapes, mode):
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, 'runs.csv'), 'w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=['case', 'run', 'restored', 't_restore_s', 'max_sl_absent_s',
                                          'false_close', 'note'])
        w.writeheader()
        w.writerows(results)
    summary = {}
    for case in sorted({r['case'] for r in results}):
        rs = [r for r in results if r['case'] == case]
        summary[case] = {
            'runs': len(rs), 'restored': sum(r['restored'] for r in rs),
            'max_t_restore_s': max((r['t_restore_s'] or 0) for r in rs),
            'max_sl_absent_s': max((r['max_sl_absent_s'] or 0) for r in rs),
            'false_closes': sum(r['false_close'] for r in rs),
            'pass': all(r['restored'] and (r['max_sl_absent_s'] or 0) <= BOUND_S and not r['false_close']
                        for r in rs)}
    summary['PASS'] = bool(results) and all(v['pass'] for k, v in summary.items() if k != 'PASS')
    summary['mode'] = mode
    with open(os.path.join(out_dir, 'summary.json'), 'w', encoding='utf-8') as f:
        json.dump(summary, f, indent=2)
    with open(os.path.join(out_dir, 'shapes.json'), 'w', encoding='utf-8') as f:
        json.dump(shapes, f, indent=2, default=str)
    print(json.dumps(summary, indent=2))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[1])
    parser.add_argument('--cases', default='a,b,c,d,e')
    parser.add_argument('--runs', type=int, default=20)
    parser.add_argument('--coin', default='ADA')
    parser.add_argument('--expect-mode', help='refuse before any order unless the account has this mode')
    parser.add_argument('--max-notional', type=float, default=float(os.getenv('CHAOS_MAX_NOTIONAL', '50')))
    parser.add_argument('--out', default=os.path.join(ROOT, 'chaos_out'))
    parser.add_argument('--watch-s', type=float, default=60.0, help='keep watching after a restore (false closes)')
    parser.add_argument('--i-accept-testnet-orders', action='store_true')
    args = parser.parse_args(argv)
    args.cases = [c.strip() for c in args.cases.split(',') if c.strip()]
    if set(args.cases) - set('abcdefg'):
        refuse('unknown case in %s' % args.cases)
    if set(args.cases) & set(HOLD_CASES) and args.coin != 'ADA':
        refuse('cases f and g run with --coin ADA: the hold itself is BNB')
    check_interlocks(args)
    allow_only_testnet_sockets()
    out_dir = os.path.join(args.out, time.strftime('%Y%m%dT%H%M%SZ', time.gmtime()))
    os.chdir(tempfile.mkdtemp(prefix='chaos_follower_'))
    results = asyncio.run(campaign(args, out_dir))
    return 0 if results and all(r['restored'] and not r['false_close'] for r in results) else 1


if __name__ == '__main__':
    sys.exit(main())
