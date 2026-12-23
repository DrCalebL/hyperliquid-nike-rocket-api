# Hyperliquid unified accounts: consensus build spec (2026-12-23)

Merges plans A (`plans/2026-12-23-hl-unified-accounts.md`) and B (`...-B.md`). Base: `claude/hl-entry-recovery` 3400fa1, not live.
HTL = `hosted_trading_loop.py`, FE = `follower_endpoints.py`, PG = `position_guardian.py`, MON = `position_monitor.py`. Line numbers are for 3400fa1.
Marks: [doc] official docs, [code] read in this repo, [probed] read by the plan judge on 2026-12-23 with public read-only calls (12 mainnet and 26 testnet unified accounts from the public trade
feed; no address kept), [assumed] unproven, settled by the testnet step named with it.

**Built OFF.** With `HL_ACCOUNT_MODES_ACCEPTED` unset, `disabled` or `disabled,default`, every Hyperliquid call, its weight and every result is as now.
**Build AFTER** `specs/2026-12-23-account-billing-consensus.md`, on top of its merged result; find code by function name, line numbers will have moved.
The builder makes no design decisions: if the code does not fit, stop and ask.

## 1. Facts
1. `userAbstraction` answers `unifiedAccount`, `portfolioMargin`, `disabled` (Standard), `default` or `dexAbstraction` [doc].
2. Unified: one USDC balance backs the cross positions on every USDC perp dex and spot trading. All balances and holds are in `spotClearinghouseState`; the perp user state is "not meaningful" [doc].
3. In practice only the MONEY fields of the perp state are wrong [probed]: `accountValue` is the slice locked on that dex (0.0 when flat with $2,696.96 in the account), `withdrawable` is about 0.
   `totalMarginUsed`, `crossMaintenanceMarginUsed` and `assetPositions` are live (fact 5 only adds up if they are). Our own fills must confirm it: testnet C3, C6.
4. USDC = the `balances[]` row with `token` 0. `total` includes unrealised profit [probed: over about 2 min without a trade, on 17 of 19 accounts `total` moved by exactly the change in unrealised profit; the other two were $0.03 and $0.21 off].
5. `tokenToAvailableAfterMaintenance` (pairs `[token, "value"]`) = `total` - cross maintenance - isolated margin of EVERY dex. Exact to $0.001 from main-dex figures on 30 of 38
   accounts; the other 8 had more in use, which fits positions on other dexes [probed]. It is **not documented**. Present on every unified and portfolio-margin reply, absent on every `disabled` and `default` reply [probed]. Portfolio margin also has `portfolioMarginEnabled`.
6. `hold` equals the main dex's `totalMarginUsed` when no order rests and nothing is above 10x; resting opening orders and other dexes raise it; an account with nine resting reduce-only legs showed no
   extra [probed]. That it covers spot orders is [assumed: C5].
7. Spot orders are listed with the first dex's open orders [doc], so today's dedup already refuses beside one. Orders and positions on other dexes are not listed there.
8. ADA and BNB settle in token 0 and have max leverage 10 on both networks [probed]. Weights: both clearinghouse states 2; `userAbstraction` 20 (not named in the table: default weight) [doc].
9. SDK 0.24.1 (pinned) has `Info.spot_user_state(address)` [code]. It also has actions that change the account mode. **We never call them.**

## 2. Rulings on the disagreements
| Question | Ruling | Why |
|---|---|---|
| Plan B's "live trap" | **The hole is real, the harm was overstated.** `accepted_modes()` accepts any typed name. Setup then says OK, and entries read the slice. With `withdrawable` about 0, a flat account gives equity 0: every ADA trade is missed, the delivery is used up and nobody is told. An order on wrong numbers would be too small (a cut BNB hold is possible); none too big was found. Typed `portfolioMargin` or `dexAbstraction` has the same hole. | Closed in step 1, before anything else |
| Balance reads per entry | **Two**: at sizing and inside the shot (+4 weight) | The shot re-reads positions so that nothing changed since dedup; in unified that re-read cannot see other dexes or spent USDC |
| Column for the display | **None** | Once the right balance is read, a real change on a mode switch is booked by the existing deposit rule, and an unchanged one books nothing (3.6) |
| Guardian low-collateral alarm (B7) | **Cut** | It could only send a mail; a Standard customer can empty their free margin too, unalarmed today. Guardian weight and code stay as they are |
| Locked-margin rule for ADA (B6) | **Cut** | Same reason: not a unified-only risk. The setup notice covers it |
| Named but unsupported env (`portfolioMargin` only) | **Nobody is accepted** (A), not "`disabled`" (B) | Fail closed; a wrong value must not quietly mean something else |
| `spot_user_state` in `hl_orders._INFO_METHODS` (A) | **Cut** | A missing method would stop entries for Standard customers too. `tests/test_sdk_contract.py` checks it |
| `collateralToken` check (B3), silent empty account (B), 240 s wait in the hourly check (A) | **Cut** | HL's main dex is USDC; an empty account is silent in Standard too; the hourly check no longer reads the mode for everyone |
| Other dex, or a spot order, uses the USDC | **Refuse** the entry, alarm, delivery used up | Their loss drains our trade's collateral, and no stop of ours sees it |
| BNB hold | **Own switch** `HL_UNIFIED_HOLD`, default off | It stays open for weeks |

## 3. Design
### 3.1 `hl_account.py`
```python
PERP_MODES = frozenset({'disabled', 'default'})      # money in clearinghouseState
UNIFIED = 'unifiedAccount'                           # money in spotClearinghouseState
SUPPORTED_MODES = PERP_MODES                         # step 1; step 3 changes it to PERP_MODES | {UNIFIED}
UNIFIED_HOLD_ENV = 'HL_UNIFIED_HOLD'
W_SPOT_STATE = 2

class SharedMargin(ValueError): ...                  # the USDC also backs something that is not ours

@dataclass(frozen=True)
class Balance:
    equity: float
    free: float                                      # before ENTRY_MARGIN_USE

def accepted_modes() -> frozenset: ...               # nothing named -> DEFAULT_MODES; else named & SUPPORTED_MODES (may be empty)
def unified_enabled() -> bool: ...                   # UNIFIED in accepted_modes()
def unified_hold_enabled() -> bool: ...              # env in ('1', 'true', 'yes', 'on'), stripped, lower case
def unified_balance(state, spot) -> Balance: ...     # pure; raises SharedMargin or ValueError
def display_equity(info, address, state, source) -> Optional[Display]: ... # (equity, basis, hold, empty) or None; blocking
def env_problems() -> tuple: ...             # (names in the env not in SUPPORTED_MODES, nobody is accepted)
```
### 3.2 `unified_balance(state, spot)`, in this order
A missing key, wrong type, bool or non-finite number anywhere raises `ValueError` (never `KeyError`/`TypeError` to the caller).
1. `spot` is a dict, `spot['balances']` a list, `spot['tokenToAvailableAfterMaintenance']` a list. `portfolioMarginEnabled` truthy -> `ValueError`.
2. `rows` = balances whose `token` is the int 0, `pairs` = pairs whose first item is the int 0. Never match by coin name. Both empty -> first read `totalMarginUsed`,
   `crossMaintenanceMarginUsed` and every position's `szi` from `state`; unreadable or any non-zero -> `ValueError`, else `Balance(0.0, 0.0)`. Otherwise exactly one of each, else `ValueError`.
3. `total`, `hold` from the row, `after` from the pair. `hold < 0` -> `ValueError`.
4. `used = state['marginSummary']['totalMarginUsed']`; `maint = state['crossMaintenanceMarginUsed']` + `position.marginUsed` of every `assetPositions` entry whose `position.leverage.type` is `isolated`.
5. `gap_maint = total - after - maint`, `gap_hold = hold - used`, `tol(x) = max(0.01, 0.02 * x)` (prices move between the two reads).
   - `gap_maint < -tol(maint)` or `gap_hold < -tol(used)` -> `ValueError` (a stop filled between the reads: retry).
   - `gap_maint > tol(maint)` or `gap_hold > tol(used)` -> `SharedMargin`, text: `USDC also backs something else (margin $<gap_hold:.2f>, maintenance $<gap_maint:.2f>)`.
6. `Balance(total, total - hold)`. Nothing is ever added to `total`: no perp figure, no profit, no other coin.

### 3.3 `HostedTradingLoop.get_user_equity(self, info, wallet_address, mode)` (`mode` required)
- The first charge and `user_state` read stay. `mode in PERP_MODES`: today's lines, unchanged.
- `mode == UNIFIED`: `hl_rate.charge(hl_account.W_SPOT_STATE, 'trading')`, `spot = await self._call(info.spot_user_state, wallet_address)`, `b = hl_account.unified_balance(state, spot)`; return
  `_Equity(b.equity)` with `.state = state`, `.free = max(0.0, ENTRY_MARGIN_USE * b.free)`. Any other mode: `ValueError`.
- `_size_t1`, `_size_hold`, `_stress_ok` and `hl_hold_size.py` do not change: they use `equity`, `.free` and `.state`.

### 3.4 `_execute_trade_body`
- Refusal text (HTL 1486-1488): the last sentence is `Switch the Hyperliquid account to unified or standard mode` when `unified_enabled()`, else today's text.
- When the env names values outside `SUPPORTED_MODES` (wrong case or separators included), the refusal text names them inside its brackets, and the trading loop at start
  logs an error, writes one `HL_MODE_ENV_IGNORED` row and mails once. A clean env does nothing new.
- After the mode is accepted: `plan.kind == 'hold' and mode == UNIFIED and not unified_hold_enabled()` -> `hold.release()`, log line, one `log_error_to_db` row `HOLD_UNIFIED_OFF`
  (`The BNB hold is switched off for unified accounts`), **no mail** (it is the owner's own switch), return False. A later daily offer is judged afresh.
- The equity call passes `mode`. Before its general `except`: `except hl_account.SharedMargin as e: return await self._refuse_hold(user, signal, hold, 'ENTRY_SHARED_MARGIN', f"{e}: no entry was sent")`
  (`_refuse_hold` is already generic: release, one mail, one row, delivery used up). Every other error stays `ENTRY_BALANCE_UNREADABLE`: released and retried for 15 min. Never fall back to `accountValue`.
- `pooled = (float(equity), quantity * entry_price / leverage) if mode == hl_account.UNIFIED else None`, passed as the last argument to `_entry_shot`.

### 3.5 `_entry_shot(..., slot=None, min_price=None, pooled=None)`
Directly after the flat re-read and before the mid read, only when `pooled` is given: charge 2, `now = hl_account.unified_balance(state, info.spot_user_state(wallet_address))` with the `state` just read.
- `SharedMargin` -> `('ENTRY_SHARED_MARGIN', text)`; add `'ENTRY_SHARED_MARGIN': 'warning'` to the level dict in `_report_not_sent`.
- Any other exception -> `('ENTRY_RECHECK_SKIPPED', ReadFailed('balance re-read failed: ...'))`.
- `now.equity < 0.98 * sized equity` or `now.free < margin needed` -> `('ENTRY_RECHECK_SKIPPED', ReadFailed('the balance fell since sizing'))`. The existing code then releases the delivery and sizes afresh.

### 3.6 Screens and the hourly check (only when `unified_enabled()`; otherwise the old lines run alone)
`display_equity`: `spot = _read(info.spot_user_state, address, W_SPOT_STATE, source)`. Unreadable, no `balances` list, or `portfolioMarginEnabled` truthy -> None. No
`tokenToAvailableAfterMaintenance` key -> `(accountValue, 'perp')`. Key present -> `total` and `hold` of the one token-0 row; no row and no pair -> `(0.0, 'unified', empty)`, but None when the perp state is unreadable or holds margin or a position. Anything odd -> None; it never
raises. Other dexes in use do not matter here: `SharedMargin` is an entry rule.
- `balance_checker._check_user_balance`: after `current_balance` is set, call it through `asyncio.to_thread` with source `'balance'`. None -> return, write nothing. Else use its value.
- Same function: an empty answer while the last snapshot is above $10 -> wait 5 s, read perp state and spot once more (metered); only a second empty answer counts, else write nothing.
- Same function: unified with USDC `hold` above 0.01 -> write the snapshot only, no transaction row (today's rule while our own trade is open). Limit: USDC spent on a spot coin is booked as a withdrawal.
- Same function, after `diff` is known: basis is `'perp'` and `diff < -10` (any such drop, not only a halved balance) -> read the account mode (source `'balance'`, in a thread); unreadable or `unifiedAccount` -> return (any other mode books as before),
  write nothing. (If HL ever drops the undocumented field, a unified account would look nearly empty and a false withdrawal would be stored for good.)
- `portfolio_api.get_current_hl_balance`: after `account_value` is set, the same call with source `'portfolio'`; None -> return None (the screen keeps the last known balance; initialise says it could not connect).
- Deposit rule unchanged. Standard $1,000 + $500 spot -> unified $1,500 books a $500 deposit; $1,000 -> $1,000 books nothing. Limit, as for any deposit today: a change while a trade is open is not booked.

### 3.7 Mode changes
- Entries read the mode fresh each time, never cached, never guessed from balances. Unreadable -> `ENTRY_MODE_UNREADABLE`, retried.
- Between the reads: unified -> Standard loses the undocumented field -> no order, retried. Standard -> unified reads about 0 -> no order, or a smaller one.
- **While a trade is open:** closes, stops, CLOSE jobs, recovery lane, guardian and monitor do not look at the mode and must not start to. New entries follow the new mode; portfolio margin and
  `dexAbstraction` are refused. Whether HL allows the switch then, and where the USDC lands, is [assumed: C8].

### 3.8 Weight per customer
| Path | Now | Unified switched on |
|---|---|---|
| Entry, reads only | 48 (mode 20, dedup 22, equity 2, shot 4) | 52 for a unified customer, 48 for others |
| Hourly check | 2 | 4 (24 on a drop over $10 read as perp; 8 when an empty answer is read twice) |
| Balance card on the dashboard | 42, not metered today | +2, metered |
| Setup, guardian, monitor, CLOSE jobs | as now | as now |

`ENTRY_WEIGHT_RESERVE` stays 40: each entry charges before the next claim is judged, and the ceiling (1000) is 200 below HL's limit.

## 4. Customer texts (FE)
The three existing `MSG_MODE*` constants stay and are used while unified is off. While `unified_enabled()`, `verify_hl_credentials` uses:
- `MSG_MODE_U`: `This Hyperliquid account mode is not supported. In Hyperliquid, switch your account to Unified or Standard mode, then try again.`
- `MSG_MODE_WARNING_U`: `Your key is saved, but new trades will not open until your Hyperliquid account is in Unified or Standard mode.`
- `MSG_MODE_UNREAD_U`: `Your key is saved. We could not read your Hyperliquid account mode just now. New trades only open while the account is in Unified or Standard mode.`
- `MSG_UNIFIED_NOTICE`, returned as the warning for an accepted unified account, new or renewed: `Your account is in Unified mode, so we size trades from all the USDC in it, including USDC you keep for
  spot trading. Other coins do not count. New trades do not open while your USDC also backs another trade or order. Please leave enough USDC in the account while a trade is open.`

In `setup_agent`, skip the "account mode that blocks new trades" log line when the warning is `MSG_UNIFIED_NOTICE`. `setup.html` already shows `warning`. The billing spec may add its own text to
`warning`: keep its order (existing warning, a space, then the billing text).

## 5. Work order (one Sonnet builder, one commit per step, tests seen failing first)
1. **Close the hole:** `SUPPORTED_MODES = PERP_MODES`, `accepted_modes`. This step may ship alone.
2. Fakes and the "off = as now" guards (they must pass BEFORE step 3).
3. `hl_account.py` (rest, `UNIFIED` joins `SUPPORTED_MODES`) and HTL in the same commit: never one without the other.
4. FE texts. 5. `balance_checker.py`, `portfolio_api.py`. 6. Tools, runbook, gate lists, CLAUDE.md, progress note.
Then the full gate once (`GATES PASS`) and two Opus reviews: money safety; off = as now.

**Owns:** `hl_account.py`, HTL (only the functions in 3.3-3.5 and `_report_not_sent`), `balance_checker.py`, `portfolio_api.py` (only `get_current_hl_balance`), FE (constants, `verify_hl_credentials`, one log line),
`tests/fakes/fake_hl.py`, new `tests/test_unified_accounts.py`, new `tools/check_unified.py`, `tools/chaos_follower.py` (`capped` takes and passes `mode`), `tools/run_gates.py` (test name; `HL_UNIFIED_HOLD` in
`SCRUB_ENV`; `portfolio_api.py` in `MODULES`), `tests/conftest.py` (`SCRUB_ENV`), `docs/runbooks/HL_HOLD.md`, `CLAUDE.md`, `docs/progress/`.
**Existing tests to adapt:** `test_entry_kill_recovery.py` `slow(info, wallet)` takes and passes `mode`; `test_hl_rate.py` `HL_INFO_METHODS` gains `spot_user_state`; `test_sdk_contract.py` (outside the gate, real SDK) asserts the method exists.
**Never touched:** `bracket_guard`, `follower_guard`, `signal_guard`, `close_guard`, `hold_guard`, `hl_hold_size.py`, PG, MON, `hl_orders.py`, `main.py`, `setup.html`, all SQL and migrations.

**Overlap with the billing spec:** FE (`setup_agent` reply, `verify` area), `portfolio_api.py` (CSV routes), `tests/test_setup_and_broadcast.py`, `tests/conftest.py`, `tools/run_gates.py`, `CLAUDE.md`. That spec also
rewrites `main.py` and `setup.html`; this one does not need them. Never build the two at the same time.

## 6. Fakes (`FakeVenue`)
- `WEIGHTS['spot_user_state'] = 2`; `Info.spot_user_state(self, address)`; `_default_query_user_abstraction_state` returns `acct.get('mode', 'disabled')`.
- Account keys, 0 when absent: `spot_usdc`, `margin_used`, `maintenance`, `foreign_hold`, `foreign_maint`, `spot_perp_state` (extra keys to merge, for odd shapes).
- `_default_user_state`: unchanged unless the mode is `unifiedAccount`; then `marginSummary` = `{accountValue: margin_used, totalMarginUsed: margin_used}`, `withdrawable` `'0.0'`, `crossMaintenanceMarginUsed` =
  `maintenance`, and each position also has `leverage: {'type': 'cross', 'value': 10}` and `marginUsed`. All numbers are strings.
- `_default_spot_user_state`, unified: `{'balances': [{'coin': 'USDC', 'token': 0, 'total': '1000.0', 'hold': '14.5', 'entryNtl': '0.0'}], 'tokenToAvailableAfterMaintenance': [[0, '998.8']]}` with `total` =
  `spot_usdc`, `hold` = `margin_used + foreign_hold`, pair = `total - maintenance - foreign_maint`. Other modes: `{'balances': []}` without the second key.
- Real shapes (rounded, no addresses; accountValue, totalMarginUsed, own maintenance | total, hold, after): flat `0, 0, 0 | 2696.957947, 0, 2696.957947`; own margin only `239.276216, 238.408455, 107.69485 | 1307.87424,
  238.408455, 1200.17939`; other dex too `78.608595, 78.487968, 19.62229 | 815.908042, 577.154248, 508.165754` -> `SharedMargin`.

## 7. Tests (`tests/test_unified_accounts.py`)
**Off = as now (guards):** for env unset, `disabled`, `disabled,default`: the ordered call list and the weight of an ADA entry, a hold entry, a balance check and a portfolio read equal lists written down from 3400fa1; no `spot_user_state`.
**Step 1 (fails today):** env `portfolioMargin`, `dexAbstraction`, `brandNew` -> nobody accepted; `disabled,portfolioMargin` -> only `disabled`; before step 3 the same for `unifiedAccount`. Entry and setup both refuse.
**`unified_balance`:** the three real shapes; `{'error': ...}`, None, text; field missing, renamed or not a list; `portfolioMarginEnabled`; NaN, None or bool numbers; row without pair, pair without row, two rows; a coin named
USDC with another token ignored; no USDC -> 0; negative gap beyond tolerance -> `ValueError`; a 1% price move beside our own slot passes; own isolated leg is not "shared".
**Entries, unified on:**
- Flat $1,000: the ADA size and leverage equal Standard at $1,000 (today 0). Adding HYPE and USDT balances changes nothing.
- BNB hold open (total 1000, margin 150, profit already in total): equity is 1000, free 0.95 x 850. The two-stop check refuses a thin account and passes a funded one.
- Another dex's position; another dex's order (hold only); a hold with no listed order: no IOC, one mail, one `ENTRY_SHARED_MARGIN` row, delivery used up.
- Spot read fails or loses the field: released, one mail, entered exactly once on the next poll.
- In the shot: USDC 1000 -> 400; the mode turned Standard; foreign margin appeared: no IOC, the pre-row ends `not-entered`; the first two are released, the last is used up.
- Hold: refused without a mail while `HL_UNIFIED_HOLD` is unset, ADA still enters; with it, the same size as Standard.
**Open trade, then the mode becomes unified, portfolio margin or unreadable:** guardian repairs the stop, the CLOSE job sells, the monitor records; none of them calls `spot_user_state` or reads the mode.
**Setup:** off -> texts as now; on -> 200 with the notice; portfolio margin -> 400 `MSG_MODE_U`; a renewal is stored in every case.
**Screens, unified on (a small recording connection):** snapshot = `total`; 1000 -> 1000 writes no transaction row; 1000 -> 1500 one deposit; unreadable or portfolio margin writes nothing; field gone and the mode still
unified: nothing written; a real Standard withdrawal is still booked; `get_current_hl_balance` returns `total`, and None when unreadable.

## 8. Owner's testnet checklist
Testnet money only, never a live key. Needed before `unifiedAccount` goes into the live env; not needed for building.
`tools/check_unified.py`: read-only, asks for the public address, stores nothing, sends no order. Testnet (needs `ROCKET_TESTNET=1`) unless `--mainnet` is given. Prints mode, `accountValue`, `totalMarginUsed`, `total`,
`hold`, `after`, both gaps, positions, open orders, summed unrealised profit, and OK / SHARED / UNREADABLE from the real `unified_balance`.

| # | Do | Read | Pass | A fail means |
|---|---|---|---|---|
| C1 | Unified test account, about $1,000 USDC, nothing open; run the tool | mode, `total`, `hold` | `unifiedAccount`; `total` = balance in the app; `hold` 0; OK | Stop: wrong balance field |
| C2 | Same account in Standard; also a new account never switched. Then switch back to Unified | mode, `after` | `disabled`, no `after`. Note what the new one says | Screens would mix up the modes: stay off |
| C3 | In the app buy about $50 ADA, 5x cross | position, `hold`, gaps | Size right; `hold` about $10; OK | Positions or margin unreadable: **stop the project** |
| C4 | Add a stop and a take profit (reduce-only). Run twice, 5 min apart, no trading | `hold`, gaps, `total`, profit | Still OK; change of `total` = change of profit within $0.05 plus funding | Our own legs would block the second trade, or profit is counted wrongly: stay off, tell Claude |
| C5 | Close all. Place a far-away $20 spot USDC buy order; cancel it before C6 | open orders, `hold` | The order is listed; SHARED | Listed but not SHARED: fine, dedup still refuses. Not listed and OK: stay off |
| C6 | In PowerShell set `HL_ACCOUNT_MODES_ACCEPTED` = `disabled,default,unifiedAccount` and `HL_UNIFIED_HOLD` = `1`, then the chaos run of `docs/runbooks/HL_HOLD.md`, cases a-g, `--runs 5` | summary | Every run restored, no false close, no "no position opened" | Stay off, keep the output folder |
| C7 | Open a tiny position on another USDC dex, if testnet has one | gaps | SHARED | Stay off. No such dex: note it, the mainnet probe stands |
| C8 | With a small ADA trade and its stop open, switch Unified -> Standard -> Unified | did HL allow it, position, stop, where the USDC is | Refused by HL, or position and stop survive | Tell customers never to switch during a trade |
| C9 (only for `HL_UNIFIED_HOLD`) | With BNB open, try to spend and to withdraw ALL free USDC | `total`, `hold` | HL never lets `total` fall below `hold` | Leave `HL_UNIFIED_HOLD` off |
| C10 | Tool with `--mainnet` on ONE own live unified account | as C1 | OK | Stay off |

**Go-live:** deployed with the env unchanged -> C1-C8 and C10 pass -> set `HL_ACCOUNT_MODES_ACCEPTED` to `disabled,unifiedAccount` (plus `default` only if C2 proved it; never `unifiedAccount` alone:
the list replaces the default, so Standard customers would be refused) with only the owner's own account on `ENTRY_USER_ALLOWLIST` -> then others. After C9 and a good ADA period: `HL_UNIFIED_HOLD=1`.
**To stop unified customers:** take them off `ENTRY_USER_ALLOWLIST` (if it is `*`, first replace it with named users); closes and stops go on. Do not remove `unifiedAccount` from the env while they are customers: the hourly check would read about 0 again and book a false withdrawal.

## 9. What stays unproven or accepted
- `tokenToAvailableAfterMaintenance` is undocumented. If HL drops it, unified entries stop with an alarm; open trades stay protected.
- The docs call the perp state "not meaningful"; we rely on its positions because the numbers add up and C3 and C6 test it. HL could change that.
- After our entry a customer can open trades on another dex, buy coins or withdraw. We do not resize and do not alarm. The same is true of free margin in Standard.
- Foreign use smaller than the tolerance (2% of our own margin) is not seen. A price jump over 2% between two reads can refuse a good entry.
- HL's liquidation point in unified (ratio 1.0) is not in the docs. Our two-stop rule keeps 1.25 x maintenance.
- Until the switch is on, a customer who moves to unified still gets wrong screens and possibly a false withdrawal, as today; if flat, the first check after switching on books it back as a deposit.
- `portfolio_api` always reads mainnet, so its screen cannot be tried on testnet. Bills use recorded trades, never a balance: the mode cannot change a bill [code].

## 10. Owner decisions (the build goes ahead now on the defaults)
1. **Size from all USDC in a unified account, spot money included?** HL keeps one pool and does not say which part is for trading. *Recommend and default:* yes, and say so at setup. Who wants money kept apart uses Standard.
2. **Refuse a new trade while the customer's USDC also backs another dex or order?** *Recommend and default:* yes. Cost: customers active on other dexes miss our trades.
