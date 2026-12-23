# Unified accounts on the HL follower: build plan (2026-12-23)
Base: `claude/hl-entry-recovery` 3400fa1. Status: plan only, nothing built. Owner ruling (closed): unified stays refused until the owner's testnet run proves it; portfolio
margin stays refused. **With `HL_ACCOUNT_MODES_ACCEPTED` unchanged, behaviour is exactly as now.**
**Conclusion: the code can be built now, switched off. Switching it on waits for the testnet checklist (section 8).**
Marks: [doc] official docs, [code] read here or in SDK 0.24.1, [probed] read-only public info calls on 2026-12-23 (32 mainnet and 25 testnet addresses taken from public
recent trades: 20 unified, 12 `default`, 23 `disabled`, 2 portfolio margin), [assumed] needs the test named with it.
HTL = hosted_trading_loop.py, FE = follower_endpoints.py, PG = position_guardian.py, MON = position_monitor.py.
Docs: D1 = https://hyperliquid.gitbook.io/hyperliquid-docs/trading/account-abstraction-modes , D2 = .../for-developers/api/info-endpoint , D3 = D2 + /perpetuals , D4 = D2 +
/spot , D5 = .../for-developers/api/rate-limits-and-user-limits , D6 = .../trading/margining , D7 = .../for-developers/api/exchange-endpoint (`...` = the same docs root).

## 1. Facts
**Modes.** `userAbstraction` answers exactly `unifiedAccount`, `portfolioMargin`, `disabled`, `default` or `dexAbstraction` [doc D2].
- `disabled` = Standard: separate perp and spot balances [doc D1]. `dexAbstraction`: discontinued; USDC defaults to the perp balance, other collateral to spot; cross margin
  on HIP-3 dexes "does not behave intuitively" [doc D1]. Keep it refused.
- `default` is not explained in the docs. All 12 probed kept a separate perp balance and read like Standard; an unused address also answers `default` [probed]. So the perp
  formula fits `default`; the owner still adds it only after testnet run 1, as the spec says.
- The setting can be changed by the user, or by an agent key (`agentSetAbstraction`: `i`/`u`/`p`) [doc D7]. **We never send either action.**
**What differs in unified.** "Unified account and portfolio margin show all balances and holds in the spot clearinghouse state. Individual perp dex user states are not
meaningful" [doc D1]. The perp page says: use the spot endpoint for the trading balance [doc D3, D4].

| Need | Standard: `clearinghouseState` | Unified: `spotClearinghouseState`, `balances[]` row with `token` 0 (USDC) |
|---|---|---|
| Account value | `marginSummary.accountValue` | `total` |
| Free margin | min(`withdrawable`, accountValue - totalMarginUsed) | `total` - `hold` |
| Maintenance in use | `crossMaintenanceMarginUsed` (this dex only) | `total` - `tokenToAvailableAfterMaintenance[0]` (every dex, isolated margin included) |

- `total` **includes unrealised profit**: six accounts without a fill, five looks over 3 min: `total` moved by the same amount as their summed unrealised PnL (for example
  +5.3448 and +5.3448; +1.5793 and +1.5793); the few differences were cents to $6 on a $200,000 account (reads a moment apart, funding) [probed]. The docs do not say it in
  words; D1's ratio formula needs it.
- `tokenToAvailableAfterMaintenance` = `total` - cross maintenance - isolated margin. Exact to $0.003 on 17 of 20 unified accounts; the other three were $83 to $659 lower,
  on accounts using other (HIP-3) dexes [probed]. Not documented. It was present on all 20 unified and both portfolio accounts and absent on every `default` account and all
  12 `disabled` ones looked at. Portfolio accounts also carry `portfolioMarginEnabled: true` [probed].
- `hold` is at least the initial margin over all dexes; above 10x it was 10% of notional, the transfer rule of D6 [probed]. Its exact formula is not documented, and on two
  accounts it was a few dollars above the margin in use. `total - hold` was at or below `activeAssetData.availableToTrade` on all accounts, to within $0.20 (reads a moment
  apart) [probed]. So it can understate free margin, never overstate it. ADA and BNB have max leverage 10 on both networks [probed].
- `clearinghouseState.accountValue` in unified is roughly the margin locked on that dex: 0 when flat, $794 where `total` was $25,478 [probed].
- **What still reads the same:** `assetPositions` (`szi`, `entryPx`, `leverage`, `marginUsed`) and `crossMaintenanceMarginUsed` are filled in and used by HL's own unified
  formula [doc D1, probed]. `userFills` (ids, `cloid`) and `orderStatus` answer normally [probed]; `frontendOpenOrders` answers a list, but no probed account had an order
  resting, so its rows are [assumed: C5]. "Not meaningful" therefore covers the money figures (`marginSummary`, `crossMarginSummary`, `withdrawable`), not positions.
- Liquidation ratio = summed cross maintenance / (`total` - isolated margin), per collateral token [doc D1]. The trigger (1.0) is not stated for unified; it follows from D6
  [assumed]. Our two-stop rule stops at 0.8, so it holds with a margin.
- USDC-margined perps on other dexes share the same USDC [doc D1, D6]. Only USDC backs ADA and BNB (`collateralToken` 0) [probed]; USDT, HYPE etc. never count.
- Weights: `clearinghouseState`, `spotClearinghouseState`, `orderStatus` 2; `userAbstraction`, `activeAssetData` 20 [doc D5]. Unified accounts are limited to 50,000 actions
  a day [doc D1]; irrelevant at our volume.
- SDK 0.24.1 has `Info.spot_user_state(address)` (info.py:130) and `query_user_abstraction_state` (info.py:634); no `activeAssetData` helper [code].

## 2. Every read whose number is wrong or missing in unified
| Where | Used for | If a unified account slips through today |
|---|---|---|
| HTL:1107-1120 `get_user_equity` | sizing equity and `.free` | flat: 0 -> "No equity", trade missed, delivery used up. Beside a hold: only about the hold's margin -> ADA far too small, or refused. Never too big in what was probed |
| HTL:1895 `_size_t1`, 1915-1917 | 2% risk, leverage to fit | as above, through `equity` and `equity.free` |
| HTL:1992 `_size_hold` -> hl_hold_size.py `size` | hold quantity, free-margin cap, two-stop cut | flat: `HOLD_NO_EQUITY` (HTL:1501-1506). Beside ADA: too small, or refused |
| HTL:2023 `_stress_ok` -> `two_stop_ok` | ADA and hold together | equity too low -> `ENTRY_MARGIN_STRESS`. With `total` alone it would miss maintenance on other dexes (3.3) |
| HTL:1297-1307 dedup, HTL:2142-2145 shot | "any open position blocks" | positions still seen; positions on **other dexes are not** (read without `dex`). Harmless in Standard, shared collateral in unified |
| balance_checker.py:146-150 | hourly snapshot, deposit/withdrawal detection (163-183) | records 0 or the locked margin; can book a false withdrawal, later a false deposit |
| portfolio_api.py:157-164 | live balance, `last_known_balance` (351), initial capital (227-269) | dashboard shows about $0 when flat; initialise says "balance is $0" |
| admin_dashboard.py:154-172, 436-466 | total customer money | sums the wrong `last_known_balance` |
| tools/chaos_follower.py:92-99 `capped` | testnet size cap | `min(real.free, equity)` = 0 -> the chaos run opens nothing |
**Not affected:** guardian (PG:525, 1189, 2255) and monitor (MON:790) read only positions; CLOSE jobs, fills and cloid lookups. Equity curve (portfolio_api.py:651-656,
823-865) = initial capital + recorded trades, so only its start value. Billing: no balance or `user_state` read in `billing_service_30day.py`; profit comes from our own
fills [code]. The only guard today is the mode check at HTL:1480-1492 (entries) and FE:233, 238 (setup). It works. Warning: `accepted_modes()` (hl_account.py:22-25) would
accept `unifiedAccount` or `portfolioMargin` as soon as someone types it in the env, with the wrong numbers.

## 3. Design
**3.1 One place: `hl_account.py`** (pure arithmetic plus the existing charged reads; no DB, no web).
```python
PERP_MODES = frozenset({'disabled', 'default'})        # money in clearinghouseState
UNIFIED = 'unifiedAccount'                             # money in spotClearinghouseState
SUPPORTED_MODES = PERP_MODES | {UNIFIED}               # nothing else trades, whatever the env says
W_STATE = 2

class MarginElsewhere(ValueError): ...                 # unified: positions on another perp dex share this USDC

@dataclass(frozen=True)
class Balance:
    equity: float
    free: float                                        # before ENTRY_MARGIN_USE

def accepted_modes() -> frozenset      # named = env values; none named -> DEFAULT_MODES; else named & SUPPORTED_MODES (may be empty)
def unified_enabled() -> bool          # UNIFIED in accepted_modes()
def perp_balance(state) -> Balance     # today's formula moved here, unchanged
def unified_balance(state, spot) -> Balance
def display_equity(info, address, source) -> Optional[tuple]   # (equity, 'perp' | 'spot'); only called when unified_enabled()
```
`perp_balance`: equity = accountValue, free = min(withdrawable, equity - totalMarginUsed). All readers raise on a missing or non-finite field.
**3.2 `unified_balance(state, spot)`**, in this order:
1. `spot['balances']` must be a list and `spot['tokenToAvailableAfterMaintenance']` a list of pairs, else `ValueError`. The second field missing = the account left unified
   between two reads. `spot.get('portfolioMarginEnabled')` truthy -> `ValueError`.
2. The USDC row is the one with `token == 0` (never by coin name). No row and no pair for 0 -> `Balance(0.0, 0.0)`. Only one of the two -> `ValueError`.
3. `total`, `hold`, `after` finite; `equity = total`; `free = total - hold`.
4. `own` = `state['crossMaintenanceMarginUsed']` + `marginUsed` of every isolated entry in `assetPositions`; `gap = (total - after) - own`; `tol = max(0.10, 0.02 * own)`.
   `gap > tol` -> `MarginElsewhere`. `gap < -tol` (a stop filled between the reads) -> `ValueError`.
**3.3 Why other-dex positions refuse the entry.** The service already refuses beside any foreign position. In unified such a position shares our collateral, and neither its
stop nor its possible loss is known to us, so the two-stop rule cannot be computed. The gap check costs no extra read. It cannot see a tiny one (under about $0.10
maintenance), nor an order resting there; its margin is in `hold`.
**3.4 HTL `get_user_equity(self, info, wallet_address, mode)`** (`mode` required, no default):
- as now: charge 2, `state = await self._call(info.user_state, ...)`.
- `mode in PERP_MODES` -> `perp_balance(state)`. `mode == UNIFIED` -> charge 2, `spot = await self._call(info.spot_user_state, ...)`, then `unified_balance(state, spot)`.
  Any other mode -> `ValueError`.
- `_Equity(balance.equity)`, `.state = state` (positions stay from there), `.free = max(0.0, ENTRY_MARGIN_USE * balance.free)`.
- Caller HTL:1497 passes the `mode` read at 1480. Add `except hl_account.MarginElsewhere` before the general one: `hold.release()`, one mail and one error row
  `ENTRY_OTHER_DEX_POSITION`, return False (delivery used up, like any foreign position). All else stays: other errors -> `ENTRY_BALANCE_UNREADABLE`, released and retried
  within 15 min. `_size_t1`, `_size_hold`, `_stress_ok` and `hl_hold_size.py` do not change: they take `equity`, `.free`, `.state`.
**3.5 Mode: read, cache, change.**
- Entries: read fresh every time (HTL:1480), **never cached**. Unreadable -> `ENTRY_MODE_UNREADABLE`, released. Never infer the mode from balances.
- Changed between the mode read and the balance read: unified -> Standard loses the maintenance field -> unreadable -> retry with a fresh mode. Standard -> unified reads
  about 0 perp value -> no entry or a smaller one (a missed trade, never a bigger one).
- Changed while a trade is open: closes, stops, guardian and monitor do not use the mode and go on. New entries follow the new mode; portfolio margin or `dexAbstraction` ->
  refused. Whether HL allows the switch with a position open, and where the USDC lands, is [assumed: C8].
- Display only: `display_equity` keeps the mode per address for 600 s in a module dict (time from `hl_rate._clock`); a failed read is not cached and returns None (the last
  known balance stays). Modes outside `SUPPORTED_MODES` return None.
**3.6 Balance display** (only when `unified_enabled()`; else today's lines run untouched, no extra call):
- `balance_checker._check_user_balance`: before the reads wait in 1 s steps, 240 s at most (then skip this user this hour), while `hl_rate.window()[0] + 22 > 400`, so that
  the hourly run leaves room for the guardian. Then `display_equity` in a thread.
- New nullable column `follower_users.hl_balance_basis VARCHAR(8)` (NULL = `perp`), added beside `last_known_balance` (main.py:311-314 pattern); raw SQL only, **not** in
  the ORM model. When the basis differs from the stored one and an earlier snapshot exists: book the whole difference as deposit/withdrawal, also with a trade open, note
  "Account mode changed: USDC counted differently"; snapshot, booking and new basis in one transaction. Without it the newly counted spot USDC would show as trading profit
  for good.
- `portfolio_api.get_current_hl_balance`: `display_equity` in a thread. For up to an hour after a mode change the dashboard profit can be off.
**3.7 HL weight per user:** entry +2 (one spot read); setup +0; guardian, monitor, CLOSE +0; hourly balance 2 -> 24 at most (user state 2, spot 2, mode 20); dashboard view
+2, or +22 when the mode is not cached. With unified off: +0 everywhere.
**3.8 `hl_orders._INFO_METHODS`** gains `spot_user_state` (start-up SDK check; 0.24.1 has it).

## 4. Messages to customers (FE; the existing constants stay and are used while unified is off)
- `MSG_MODE_U`: "This Hyperliquid account mode is not supported. In Hyperliquid, switch your account to Unified or Standard mode, then try again."
- `MSG_MODE_WARNING_U`: "Your key is saved, but new trades will not open until your Hyperliquid account is in Unified or Standard mode."
- `MSG_MODE_UNREAD_U`: "Your key is saved. We could not read your Hyperliquid account mode just now. New trades only open while the account is in Unified or Standard mode."
- `MSG_UNIFIED_NOTICE` (returned as `warning` when an accepted account is unified; setup.html already shows it): "Your account is in Unified mode. All USDC in it, including
  USDC you use for spot trading, counts as your trading balance. Only USDC counts, not other coins. New trades do not open while you hold any other perp position." Do not
  write the "mode that blocks new trades" log line for this one.
- HTL refusal (to the admin): "Switch the Hyperliquid account to unified or standard mode" when enabled, else today's text.
- `ENTRY_OTHER_DEX_POSITION`: "The unified account has margin in use on another perp dex, which shares the same USDC: no entry was sent".

## 5. Files and order (one Sonnet builder)
1. `tests/fakes/fake_hl.py`, new `tests/test_unified_accounts.py` (seen failing). 2. `hl_account.py`, `hl_orders.py`. 3. HTL (`get_user_equity`, its one caller, refusal
   text). 4. FE messages. 5. `balance_checker.py`, `portfolio_api.py`, the column in `main.py`. 6. `tools/chaos_follower.py`, new `tools/check_unified.py`. 7. The lead adds
   the test file to `tools/run_gates.py` and updates CLAUDE.md and the runbook.
- Existing callers to adapt: `slow(info, wallet)` in tests/test_entry_kill_recovery.py:503 and `read(info, wallet)` in chaos_follower.py:94 -> take and pass on `mode`. Add
  `spot_user_state` to `HL_INFO_METHODS` in tests/test_hl_rate.py:155.
- Do not touch: `bracket_guard`, `follower_guard`, `signal_guard`, `close_guard`, `hold_guard`, `hl_hold_size.py`, PG, MON, any entry SQL.
- The account/billing fixes planned the same day may edit the same files: build one after the other, not at the same time.

## 6. Fakes
`FakeVenue`: `WEIGHTS['spot_user_state'] = 2`; `Info.spot_user_state(address)`; account keys `mode` (default `disabled`), `spot_usdc`, `maintenance`, `margin_used`,
`elsewhere` (margin on other dexes), all 0 unless set. `_default_query_user_abstraction_state` returns `mode`.
- `_default_user_state`: unchanged for `disabled`/`default` (it may gain `crossMaintenanceMarginUsed`). Unified: `accountValue` = `totalMarginUsed` = `margin_used`,
  `withdrawable` 0, `crossMaintenanceMarginUsed` = `maintenance`, positions as now.
- `_default_spot_user_state`: unified -> `balances` [USDC, token 0, `total` = `spot_usdc`, `hold` = `margin_used` + `elsewhere`] and `tokenToAvailableAfterMaintenance` [[0,
  total - maintenance - elsewhere]]; others -> `{'balances': [...]}` without that field.
- Real shapes as fixtures (rounded, no addresses): flat: total 91.658902, hold 0, after 91.658902. One cross position: total 1044.489974, hold 14.53517, after 1043.276216,
  maintenance 1.213758. Other dex: total 25477.966038, hold 2111.74103, after 24468.278699, maintenance 351.168939.

## 7. Tests (failing first unless marked "guard")
**Off = as now (guard):** env unset, `disabled`, and `disabled,default`: the ordered call list of a t1 entry, a hold entry, a balance check and a portfolio read is the same
as before the change, no `spot_user_state` anywhere; the five-mode refusal tests stay as they are.
**Modes:** env `portfolioMargin`, `dexAbstraction` or `brandNew` -> nobody is accepted; `disabled,portfolioMargin` -> only `disabled`.
**Arithmetic:** the three real shapes -> equity, free, and `MarginElsewhere` for the third; missing field, `portfolioMarginEnabled`, NaN, `None`, a string body, USDC row
without pair and pair without row -> `ValueError`; a coin named USDC with another token index is ignored; no USDC -> 0.
**Entries, unified on:** flat $1,000 (perp value 0) -> ADA quantity equals the Standard quantity at $1,000 (**today 0**). ADA beside a hold sized from `total`, not from
locked margin. `hold` leaves too little -> leverage raised; does not fit at 10x -> `ENTRY_MARGIN_TOO_SMALL`. Two-stop check: thin account refused, funded one entered. BNB
hold on a flat unified account: same quantity as Standard. Other-dex margin -> no order, one alarm, one row. Spot read times out -> released and entered once on the next
poll. Mode flips after the mode read, both ways -> never a larger order than either correct size. A mode flip with an open row -> CLOSE, guardian repair and monitor
unchanged, no `spot_user_state` call from them.
**Setup:** unified off -> 400 as now; on -> 200 with the notice; portfolio margin -> 400 with `MSG_MODE_U`; renewals always stored.
**Display, unified on:** snapshot = `total`; basis change books one deposit and only once, also after a restart and with a trade open; a failed mode read writes nothing; 60
users never pass weight 400 from this source; the mode is cached 600 s for display and never for entries.
**Column:** the new SQL on a real Postgres 17. Then the full gate once, and two Opus reviews (money safety; off = as now).

## 8. Owner's testnet checklist
Not needed for building; **needed before `unifiedAccount` goes into the live env.** Testnet only, never a live key. `tools/check_unified.py` (new, read-only, refuses
without `ROCKET_TESTNET=1`, testnet hosts only, asks for the public address, places nothing) prints mode, `accountValue`, `total`, `hold`, `after`, positions, summed
unrealised PnL, `availableToTrade` for ADA, and PASS/FAIL per line below.
Read only:
- **C1** `ROCKET_TESTNET=1`; account in Unified with about $1,000 test USDC, flat. Expect mode `unifiedAccount`, `accountValue` 0, `total` = the balance shown in the app,
  `hold` 0, `after` = `total`.
- **C2** The same account in Standard: mode `disabled`, no `tokenToAvailableAfterMaintenance`. A fresh account never switched: note whether it is `default` and that the
  USDC sits in the perp balance.
Small orders, by hand in the testnet app, account in Unified:
- **C3** Buy about $50 ADA at 5x cross. Expect `hold` $10 (notional / 5) or slightly more, `after` = `total` - 2.50 (notional / 20), `total - hold` at or up to $2 below
  `availableToTrade`, position `szi` right.
- **C4** Run the check twice, minutes apart, with no trade between: change of `total` = change of unrealised PnL, within $0.05 plus funding.
- **C5** Add a stop and a take profit on that position: both appear in open orders with id, `reduceOnly` and trigger price; `hold` does not change.
- **C6** Close. Open a small USDC-margined perp on another dex (for example an `xyz:` market, if testnet has one): gap above $0.10, the tool says "other dex". If there is
  none, C6 stays open and rests on the mainnet probe.
- **C7** Put a small USDC spot buy order far below the price: `hold` rises by its size and free margin falls by the same.
- **C8** With a tiny ADA position open, try Unified -> Standard and back. Note whether HL refuses. If it allows it, note where the USDC lands. If it leaves the position
  without collateral, warn customers never to switch during a trade.
- **C9** In PowerShell set `$env:HL_ACCOUNT_MODES_ACCEPTED = "disabled,default,unifiedAccount"`, then the chaos run from `docs/runbooks/HL_HOLD.md`, cases a-g, 5 runs each.
  Expect every case restored, no false close, entries not refused, `update_leverage` ok.
- **C10** The chaos run caps its sizes, so the tool also prints the size for 2% risk and a 2% stop from the real reads: expect a notional equal to `total`.
**All pass** -> the owner may add `unifiedAccount` live, after the Standard go-live steps, first for one own account. A failed C1, C3, C4, C5 or C9 = stay off.
## 9. Known limits
- A customer can open positions on another dex after our entry; in unified these share the collateral. Same risk as a manual ADA trade today.
- One undocumented field (`tokenToAvailableAfterMaintenance`) is required. If HL drops it, unified entries stop with an alarm; trades stay protected.
- `portfolio_api` always reads mainnet (portfolio_api.py:155) and its reads are not metered while unified is off. Existing; not part of this work.
- Not read: `main.py` beyond lines 311-314 (a privacy hook refused the wider read), so its texts about account modes were not checked.
## 10. Owner decision
In Unified, should **all** USDC count as the trading balance? Recommended: **yes, and say so at setup.** HL gives no way to tell spot money from trading money, and the
account really is one pool. A customer who wants to keep USDC out can use Standard mode or a separate account.
