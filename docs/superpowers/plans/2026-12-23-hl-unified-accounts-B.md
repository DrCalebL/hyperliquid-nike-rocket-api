# Hyperliquid unified accounts: plan B (money-safety view), 2026-12-23
Independent of the other planner's file (not read). Base: 3400fa1. Nothing here is built, tested in our code or deployed.
Marks: **[doc]** official docs; **[code]** read in this repo; **[probed]** public info endpoint, 2026-12-23; **[assumed]** not proven.
HTL = `hosted_trading_loop.py`, PG = `position_guardian.py`, MON = `position_monitor.py`.
Docs, all under https://hyperliquid.gitbook.io/hyperliquid-docs/ : ABS = trading/account-abstraction-modes , SPOT = for-developers/api/info-endpoint/spot ,
INFO = for-developers/api/info-endpoint , RATE = for-developers/api/rate-limits-and-user-limits

**How it was probed.** Mainnet: only the zero address, HL's public vault and addresses printed in the docs (all answer `default`).
Testnet: accounts taken from HL's own public trades feed, about 25 of them unified (test money; no address is written here).
**So every unified fact below is a TESTNET fact.** No mainnet unified account was read: that mainnet has the same shape is [assumed].
## 1. Facts
1. Unified = one balance per asset; that asset's cross positions on ALL perp dexes share it, and so does spot trading [doc ABS].
2. All balances and holds are in `spotClearinghouseState`; the perp user state is "not meaningful" [doc ABS, SPOT].
3. **The perp state does not fail loudly, it lies quietly.** `marginSummary.accountValue` is only the slice set aside for that dex:
   total 1039.83, accountValue 3.80, withdrawable 0.0; with no position it is 0.0 [probed]. An exception would be safer.
4. USDC `total` already contains unrealised profit. Over 2-4 minutes, 9 accounts did not trade: in 7, change in `total` = change in
   unrealised PnL to 4 decimals; in the other 2 the gap was 0.012-0.014, the size of the price move between our two reads [probed].
5. `total - hold` = USDC free for a new order: equals HL's own `activeAssetData.availableToTrade` within cents on accounts with no
   resting order (one has extra room on the side that reduces its position) [probed]. `hold` = margin of positions, and more when
   orders rest [probed]; that it also covers spot orders follows ABS "all balances and holds" but was not isolated [assumed].
6. An undocumented field, `tokenToAvailableAfterMaintenance`, is in the spot reply of every unified account read and of none of the 11
   `default` / `disabled` ones [probed]. For USDC (token 0) it = total - isolated margin - cross maintenance of **every** dex: 843.600256 - 17.420293
   (main) - 5.282714 (other dex) = 820.897249 exactly. It is not in the docs we read, so HL may change it without notice.
7. `assetPositions` was right in unified mode: 50 of 50 coins matched the account's last fill in the 5 accounts not trading at that
   moment; 3 accounts that were trading during the reads had mismatches [probed]. This conflicts with fact 2's wording, so our own
   testnet orders must settle it (T2).
8. The default dex's `clearinghouseState` and `openOrders` do not show another dex's positions or orders [probed]; spot orders are
   included with the first dex [doc INFO]. ADA and BNB settle in token 0 (USDC) on both networks [probed].
9. Weights: `spotClearinghouseState` 2, `userAbstraction` 20, `clearinghouseState` 2; 1200/min per IP [doc RATE].
10. The `default` accounts read (5 testnet, 5 mainnet) keep perp and spot apart, like `disabled` [probed]. What HL gives a NEW account, and
    whether `default` will always mean this, is not in the docs we read [assumed]. Portfolio-margin replies were not seen at all.
11. Setting `HL_ACCOUNT_MODES_ACCEPTED=disabled,unifiedAccount` on TODAY's build is accepted (`hl_account.py:22-29`) and would trade on
    the wrong numbers of fact 3 [code]. **Nobody may set it before U1 is deployed.**
## 2. What can lose a customer money
| # | Danger | Read today [code] | Correct source in unified mode | Rule |
|---|---|---|---|---|
| A | Oversize: perp value + spot total added, or PnL added to `total` | HTL:1107-1120 (accountValue only) | USDC `total` alone (facts 3, 4) | Never add any perp figure or any other token |
| B | Oversize: HYPE, BTC, USDT, USDH counted | not read | token 0 only, matched by index, not by name | Other tokens = 0 |
| C | Oversize: margin already used counted as free | HTL:1119 | 0.95 x (total - hold) | free <= 0 -> refused as today (HTL:1914-1927) |
| D | Another dex drains the shared USDC; dedup cannot see it | HTL:1294-1330 and PG:525 read the first dex only | fact 6: what is left after our own margin | Any foreign use -> no entry (section 3) |
| E | Undersize to nothing: flat = equity 0.0, delivery used up **with no alarm** on ADA | HTL:1501-1506 | `total` | Section 3; an empty account gets an alarm |
| F | Two-stop check wrong: too strict on the slice, too loose if a foreign loss is ignored | HTL:1992, 2023; `hl_hold_size.py:162-171` | `total`, only once D is proven empty | Check unchanged, equity replaced |
| G | Customer buys a spot token or withdraws mid-trade: collateral goes without any perp transfer | nothing checks | `total` again in the shot; locked margin afterwards | Section 3, rules 5 and 6 |
| H | Mode changes between reads, or mid-trade | mode read once, HTL:1480 | marker in the SAME reply as the balance | Marker missing -> no entry |
| I | A false "flat": monitor ends the row after 10 min flat without exit fills and cancels its legs (MON:59-60, 1098-1181); a close counts as done (HTL:558-562, 2263-2276; CLOSE job 2943-2960); guardian skips the user (PG:2255-2270) | `user_state` positions | same read (fact 7), proven by T2 | No code change; T2 failing stops the project |
| J | Wrong balances: screens and snapshots show 0 or the slice | `balance_checker.py:146-150`, `portfolio_api.py:157-164` | `total` | Section 3, rule 8 |
| K | False "withdrawal" of the whole balance, then a false "deposit", stored for good and used in shown profit / ROI | `balance_checker.py:161-180`, `portfolio_api.py:358-378` | `total`; none on a source change | Section 3, rule 8 |

**Double counting inside the stress check:** `total` is marked at the current price, and the check subtracts mark-to-stop (`hl_hold_size.py:141-159`),
so an open loss is counted once, as with `accountValue` today [code + fact 4].
**Bills:** the invoice uses `current_cycle_profit`, summed from recorded trades (`billing_service_30day.py:131-168, 238-258`), and trade
profit comes from our own fills. It reads no balance, so the mode cannot change a bill [code]. Shown profit and ROI are affected (J, K).
**J and K exist today:** a customer with a stored key who switches to unified gets them, even though entries are refused [code].
**Mode change, direction by direction.** Standard -> unified after the mode read: the slice is about 0, so no entry; safe. Unified -> standard:
the marker is gone, so no entry. After the entry: positions keep their stops; whether HL even allows the switch then is unknown (T7).
## 3. Smallest design
**`hl_account.py`**
1. `SUPPORTED_MODES = {'disabled', 'default', 'unifiedAccount'}`; accepted = env AND supported. `portfolioMargin`, `dexAbstraction` and unknown names
   stay refused even if someone types them into the env. Unset env = `disabled` only, as now. If nothing valid is left: `disabled`.
2. `read_unified(info, address, source)` -> `Unified(total, hold, after_maint)` or None. One spot read, weight 2, Decimal. None unless: `balances`
   is a list; exactly one row with int token 0; the marker has exactly one entry for token 0; all finite; hold >= 0; `after_maint <= total + 0.01`.

**Entry (HTL), only when the mode just read is `unifiedAccount`.** Every other mode runs today's code and today's reads unchanged.
3. `get_user_equity` also reads `read_unified` and returns the same `_Equity`: value = `total`, `.free` = max(0, 0.95 x (total - hold)),
   `.state` = the perp state (still used for the other slot's live size, HTL:1984, 2015). The metadata's `collateralToken` must be 0.
4. **Foreign use = refused.** Dedup has already proved that the first dex holds only our other slot. So with M = that dex's
   `crossMaintenanceMarginUsed` and U = its `totalMarginUsed`:
   `total - after_maint - M > tol` or `hold - U > tol` means USDC is backing something we cannot see (another dex's position or order, an
   isolated margin, a spot order). `tol` = $0.01 when flat, plus 2% of U beside our own slot (prices move between two reads).
   Code `ENTRY_UNIFIED_MARGIN_SHARED`, one mail, delivery used up. It extends today's rule "any position or order of the customer's own
   blocks the entry" to all dexes, for 0 extra reads. Without it, another dex's loss can liquidate our trade and no stop of ours sees it.
5. **In the shot** (`_entry_shot`, right after its flat re-read, HTL:2146-2152): `read_unified` again. Not sent, as a `ReadFailed` (retried inside the
   15 min) when it is None, `total` is under 98% of the sized equity, or 0.95 x (total - hold) no longer carries the order at its
   leverage. This closes G and H up to the IOC.
6. **The locked margin must survive the stop alone.** In unified mode a customer can spend all the free USDC afterwards; only `hold` is kept back. The BNB
   hold already meets this: size x P >= leverage x (stop loss + maintenance), with a 0.8 buffer (`hl_hold_size.py:199, 248`) [code]. ADA has no such rule:
   its leverage is raised to fit (HTL:1914-1917). For unified ADA only, require `notional / leverage >= 1.25 x (loss at stop + maintenance)`,
   lowering leverage where `free` allows, else refuse with `ENTRY_UNIFIED_MARGIN_THIN`. Size is never shrunk.
   This holds only if HL really refuses to spend `hold` (T5) [assumed].

**After entry (guardian, U2)**
7. For a user with an open row, when `unifiedAccount` is in the accepted list: one `read_unified` per pass. None on a standard account is normal (no marker), so
   it is only logged; None after this row was once seen unified -> warning. If `after_maint - loss from mark to our open stops < 0.25 x M`: alarm
   `GUARDIAN_UNIFIED_COLLATERAL_LOW` (critical, with the figures). **Alarm only**: never a sale. Stops, closes, CLOSE jobs, recovery lane are
   not gated by mode and must not become so.

**Screens (U2)**
8. One helper for `balance_checker` and `portfolio_api`, on only when `unifiedAccount` is accepted: marker present -> USDC `total`; absent -> `accountValue`;
   unreadable -> write nothing. No deposit / withdrawal row when the source differs from the previous snapshot's (needs one additive nullable column
   `portfolio_snapshots.source`; NULL counts as standard). With a marker present the mode string is read too (20): portfolio margin -> write nothing.
   In unified mode buying a spot token also looks like a withdrawal: label it "USDC balance change", not "withdrawal".
9. Setup needs no new read: `verify_hl_credentials` (`follower_endpoints.py:202-240`) already follows the accepted list. New text when unified is accepted:
   "Your whole USDC balance on Hyperliquid, spot included, counts as the account we size trades from." Refusal texts must name the modes really accepted.

**Not used on purpose:** `activeAssetData` (weight 20; proves only `free`), per-dex reads (11 dexes on mainnet, 22 each), changing the customer's mode with
their API key (`agent_set_abstraction` exists in the SDK, `exchange.py:1166`; we must never call it).
## 4. Fail-closed table (unified path)
| Case | Answer |
|---|---|
| Mode unreadable | released, retried (as today) |
| Mode `portfolioMargin`, `dexAbstraction`, new name | refused, alarm (as today) |
| Spot read fails, odd shape, no / two token-0 rows, non-finite, marker missing or renamed | `ENTRY_BALANCE_UNREADABLE`, released, retried inside 15 min, one alarm; no fallback to `accountValue` or to a formula of our own |
| `collateralToken` missing or not 0 | released as `ENTRY_NO_METADATA` |
| total <= 0; hold >= total; foreign use | refused, each **with** an alarm (an empty account is silent on ADA today) |
| Guardian's extra read fails | the pass goes on exactly as today; never blocks a stop repair or a close |
## 5. Weight per user (0 extra while the env is unchanged)
| Path | Now | Unified |
|---|---|---|
| Entry | mode 20 + equity 2 + dedup 22 + shot 4 | **+4** (two spot reads) |
| Guardian, open row, each 2 min tick | 22 | **+2** = 24; 300/min x 2 min / 24 = 25 users a tick, still the documented "about 25" |
| Balance check, hourly | 2 | **+2** (+20 only when the marker is present) |

For unified users `ENTRY_WEIGHT_RESERVE` 40 (HTL:169) becomes 44. `USER_WEIGHT` (PG:153) becomes 24 only when unified is accepted.
## 6. Tests first (each must be seen failing)
Fake venue: `spot_user_state` (weight 2), per-account `mode`, `usdc`, `foreign_maint`, `foreign_hold`; in unified mode it must return the **slice** in
`marginSummary` and `withdrawable` 0, as probed. Add the method to `HL_INFO_METHODS` (`tests/test_hl_rate.py:155`) so an uncharged call fails the gate.
1. Env unset / `disabled`: the venue call list of a full entry, guardian pass and balance check is byte-equal to today's; no spot read anywhere.
2. Env `portfolioMargin` or `disabled,portfolioMargin`: still refused.
3. Unified, flat, $1,000: size equals a standard $1,000 account's (today: 0). With $50,000 of HYPE and USDT beside it: the same size.
4. BNB slot open, total 1000, slice 150, PnL -40 already inside total: equity is 1000, not 1150 or 960; free = 0.95 x (total - hold).
5. Another dex's cross position; another dex's isolated position; another dex's resting order; a spot order: each refused, no order sent.
6. Price moves 1% between the two reads beside our own slot: not refused (tolerance).
7. Marker missing, renamed, duplicated, text, NaN; no USDC row; two USDC rows; `{'error': ...}`: no order, delivery released, one mail.
8. USDC spent between sizing and shot (total 1000 -> 400), and mode switched to standard between them: no IOC sent, delivery released.
9. ADA at raised leverage whose locked margin cannot carry its stop: leverage lowered if it fits, else refused; the size is unchanged in both.
10. Two-stop check: refused where total - losses < 1.25 x maintenance, else passes.  11. Open row, then the mode becomes unified, portfolioMargin or unreadable: guardian still repairs the stop, CLOSE job still sells, monitor still records.
12. Balance check: standard $1,000 -> unified $1,000 writes no transaction row; an unreadable read writes no snapshot.
13. Guardian: low collateral -> one critical alarm and zero orders.
Then the full gate once; Postgres 17 only for the new column (entry SQL is not touched).
## 7. Testnet run: what would DISPROVE each assumption (owner runs it; test money; a unified testnet account)
| # | Do | The plan is wrong if |
|---|---|---|
| T1 | Empty unified account, then fund it with spot USDC only | the marker is missing, the USDC row is missing when funded, or `total` differs from the deposit |
| T2 | Our service opens ADA, then BNB; read `user_state` every second for 60 s after each fill, and again after hours | **any** read shows flat, a wrong size, or no entry price while our fills say open. This stops the project |
| T3 | Hold both 10 min without trading | the change in `total` is not the change in unrealised PnL + funding |
| T4 | Place only our SL and TP (reduce-only) | `hold` rises by more than $0.01: rule 4 would refuse the second trade; subtract our own legs |
| T5 | With ADA + BNB open, try to buy a spot token and to withdraw with ALL free USDC | HL lets `total` fall under `hold`: rule 6 fails, unified holds stay off |
| T6 | Open a small position, then only an order, on another USDC dex (cross, then isolated); place a spot order | any of them leaves `total - after_maint - M` and `hold - U` both inside tolerance |
| T7 | Switch unified -> standard -> unified, flat and with a position open | it is allowed with a position open AND our reads, stop or CLOSE misbehave; note where the USDC lands |
| T8 | `update_leverage` cross, IOC, SL, TP, CLOSE and `frontendOpenOrders` with the API wallet | any reply differs in shape from standard mode |
| T9 | Shrink the account until ADA + BNB are near liquidation (testnet) | liquidation comes while `after_maint` is clearly above 0, or not once it is below 0 |
| T10 | Balance check on the account, before and after a mode switch | a deposit or withdrawal row appears |
| T11 | Before go-live: read-only on ONE mainnet unified account the owner owns | the marker, `total` or `hold` behaves differently from testnet |

`portfolio_api.py:155` always asks mainnet, so its screen cannot be used for T10 until that line follows `USE_TESTNET`. `tools/chaos_follower.py` was not
reviewed for unified mode; it uses `get_user_equity` and `user_state` (lines 93, 142, 160) and needs a unified case.
## 8. Safe to build now, and what waits
**Now, OFF (env unchanged = no new read, no new behaviour):** U1 = rules 1-6 with tests 1-11 (rule 1 first: it removes the trap in fact 11); then U2 = rules 7-9 with tests 12-13. One builder for
`hl_account.py` + HTL, one for PG + screens; then two reviews (money safety, regression with the env unset).
**Waits for testnet:** adding `unifiedAccount` to the env (needs T1-T8, T10, T11). BNB hold on unified accounts also needs T5, T9 and U2 live.
**Go-live order:** U1 + U2 deployed with the env unchanged -> testnet -> the owner's own account only (`ENTRY_USER_ALLOWLIST`) -> others.
**Turning it off again:** remove `unifiedAccount` from the env. Entries stop at once; open trades keep stops, guardian and CLOSE. But rules 7 and 8 stop too, so
screens go wrong again: first wait until no unified customer has an open row, or accept the wrong screens.
## 9. Owner decisions
1. **Size from the whole USDC balance?** Unified has no separate trading balance, so 2% risk is 2% of all USDC, including money the customer thinks of as spot.
   Recommended: **yes, and say so at setup.** The alternative is a customer-set cap: more to build, not needed to be safe.
2. **Refuse an entry when the customer also uses USDC on another dex or in a spot order?** Recommended: **yes, refuse with a clear mail.** Same as today's rule
   for their own trades on the main dex. Cost: customers active on other dexes miss trades.
3. **BNB hold on unified accounts on the same day as ADA?** Recommended: **no, ADA first**; the hold after T5 and T9, since it stays open for weeks while the
   customer can spend the shared balance.
