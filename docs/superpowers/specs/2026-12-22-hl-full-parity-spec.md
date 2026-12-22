# HL follower full parity: consensus build spec (2026-12-22)

Merges four independent plans. Replaces the wave text of `docs/superpowers/specs/2026-12-22-hl-full-parity-plan.md`.
Status: **APPROVED by the owner 2026-12-22 ("Yes, go.")** with the four recommended answers in section 11 (cross margin; refuse
unified accounts for now; second signal bot on the Kraken host with its own read-only key; the `kraken.py` lost-close change).
Build stops for a report after each wave; every go-live step still needs its own yes. Corrected by the lead after a final Opus attack (8 findings, all accepted;
marked ATTACK n). Nothing here is built, tested or deployed. Audited by reading only:
HL ae67111, Kraken 872fa7c, masters f58741f1.
Short names: HTL = `hosted_trading_loop.py`, MON = `position_monitor.py`, PG = `position_guardian.py`,
FE = `follower_endpoints.py`, OU = `order_utils.py` (HL repo unless "Kraken"/"masters" is written). T1 = the ADA strategy.
[V] = the lead read the code or the official docs. [A] = assumed, needs the proof named with it.

**Status 2026-12-23:** waves 1, 2 and 3 are built (branch only), see `docs/progress/2026-12-22-hl-parity-wave1.md`, `-wave2.md` and
`-wave3.md`; section 5 is replaced by `docs/superpowers/plans/2026-12-22-hl-wave3-build-plan.md`. Wave 4 (section 6) is to do.
Where they differ from the text below, the code and those notes win: line numbers are older, profit comes from our own fills
(not HL's `closedPnl`, 1.8 and limit 5), and 25 open-row users fit a tick, not 26 (2.1).

## 1. Scope
Goal: the HL follower does what the Kraken follower does, and both copy the Binance algo: T1 on ADA plus the BNB
chart-rule hold, entries and leader exits.

**Different from Kraken on purpose (approving this spec approves these):**
1. A live position with no row is alarmed, never closed (PG:1323-1328). Kraken closes it, a customer's own trade too.
2. The recovery row is written before the IOC, and a price at or past SL/TP is not entered. HL is ahead; keep.
3. HL reduce-only orders can rest on a flat account and block every later entry (HTL:732-743). So once a coin is proven
   flat, its leftover legs are always cancelled, also for a hold that goes to `needs_review` (Kraken leaves that stop).
4. A trade's price and profit come from closing fills only up to our row's size, so a customer's own extra ADA is not
   billed. Kraken bills all realised profit since entry (planner's reading, not rechecked by the lead).
5. A failed or expired CLOSE of a BNB hold is retried hourly while the row is active. Kraken gives up; a hold has no
   TP and no time limit, so giving up leaves the customer in a trade Binance has left.
6. New entries are refused when the customer's HL key expires too soon: under 8 days for ADA, under 30 for a hold. An
   expired key can sign neither the CLOSE nor a stop repair. Unknown expiry (NULL) is allowed, as today.
7. Entries (not CLOSEs, not the guardian) need the user on `ENTRY_USER_ALLOWLIST`; blank = nobody, `*` = everyone.
   Without it any customer can join the owner-only stage by pressing Start (FE start_agent sets only `agent_active`).
8. Shadow mode also raises a critical alarm for a short or moved SL.

**Not relayed by either follower:** Binance's hold ADD/TRIM. They only follow the leader's own deposits and withdrawals
(masters `rocket_twin/hold.py:52, 933-974`). Settled by the owner on 2026-11-13 ("No ADDs or TRIMs",
Kraken-follows-Binance spec item F), so it is not asked again (ATTACK 8); customers are told about withdrawals (step 10).

**Rules for every task:** `bracket_guard`, `follower_guard`, `signal_guard`, `close_guard` stay byte-identical; no edits.
Failing test first. New SQL also runs on real Postgres 17 (`tests/test_entry_sql_pg.py` style; entry SQL is hash-pinned).
Each task writes its own new test file. The coordinator alone edits `tools/run_gates.py`, `CLAUDE.md` and `docs/`.

## 2. Facts that shape the design
- [V] A 200 reply with an unreadable body becomes `{'error': ...}` in the SDK; OU:224-259 turns that into
  `HLOrderRejected`, and the IOC is sent again, up to 3 times. **This is a double-entry path.**
- [V] SL and TP are re-sent after any exception (OU:346-355, 426-435). A 10 s timeout alone would add duplicate stops.
- [V] `_FillMeter` counts nothing when `order()` raises (HTL:389-397), so `_close_share` can close more than our share.
- [V] MON:344-421: any reply without `assetPositions` falls through to "closed"; the exit price is the newest fill of the
  coin, which can be the entry; then TP/SL is guessed and the other leg cancelled.
- [V] BNB CLOSE is refused with 422 by default (FE:70, 89-91, 455), and the sender treats 422 as final
  (masters `close_outbox.py:50`).
- [V] `rec_from_row` returns None without a TP; the lane then market-closes the position (PG:675-686, 747-773).
- [V] The entry claim needs `signals.created_at` under 15 min (HTL:110-116); a hold re-offer reuses a days-old signal.
- [V] The signal's leverage comes from the master's `follower_leverage` (masters `kraken.py:4008`; value 2 per two
  planners). At 2% risk, margin exceeds equity once the stop is nearer than 1%. An error returned by `update_leverage`
  is ignored (HTL:907-912). Kraken raises leverage (Kraken HTL:1105-1135).
- [V] `LEADER_FOLLOW=observe` still broadcasts entries, without the Binance gate, and sends no leader exits (masters
  `leader_follow_kraken.py:704-740, 758-770`; `kraken.py:4028-4030`). **Observe is not a dry run.**
- [V] An entry POST that times out leaves `broadcast=False`; a later leader exit then sends no CLOSE (masters
  `kraken.py:4030-4036`, `leader_follow_kraken.py:536-544`).
- [V, docs] `orderStatus` accepts an oid or a cloid (weight 2) and answers `unknownOid`. `expiresAfter` rejects a late
  action. In unified / portfolio-margin mode the perp user state is "not meaningful"; balances are in the spot state,
  and unified is the mode HL recommends for most users. Cross liquidation does not depend on the leverage setting.
- [A] A repeated cloid is rejected: the docs do not say. Nothing below relies on it.
- [A] `frontendOpenOrders` and fills return the cloid: the docs' examples do not show it. The design uses `orderStatus`.
## 3. Wave 1: make what exists safe
Must ship as one deploy: 1.3, 1.4, 1.8 and 1.9 together. Timeouts without the resolver make things worse.
### 1.1 Pin the SDK, extend the fake venue
Files: `requirements.txt`, `tests/fakes/fake_hl.py`, new `tests/test_sdk_contract.py` (outside the gate: needs the package).
- Pin one exact `hyperliquid-python-sdk` version (today `>=0.8.1`, so any deploy may change signing). Prefer the version
  the live build log shows, if it has every item below.
- Contract: `Info`/`Exchange` take `timeout`, `meta`, `spot_meta`; `order(..., cloid=)`; `cancel_by_cloid`;
  `set_expires_after`; order status by oid and by cloid.
- At start-up check these by signature. Any missing: critical alarm and no new entries; closes, monitor and guardian run.
- The fake stores cloids, answers `orderStatus`, honours the expiry, and can simulate: accepted-then-raised, never landed,
  landed late, unreadable 200, 429.
- Tests first: cloid round trip through orderStatus; an order after its expiry is refused; a missing SDK method blocks
  entries and alarms. Depends on: nothing.
### 1.2 New `hl_orders.py`: client order id, submit, resolve
Files: new `hl_orders.py`, new `tests/test_hl_orders.py`.
- **Cloid** (16 bytes): service tag 4, version 1, leg 1 (entry/SL/TP/close), `open_positions.id` 4, sequence 6. Entry and
  entry-path legs use sequence 1..3, so a new process can rebuild them. Guardian orders use epoch ms and need no storage.
  Close orders are stored before they are sent (1.4, ATTACK 1). Never reuse a cloid for a new attempt.
- **submit()**: under a per-Exchange lock set `expires_after` = now + 15 s, call `order(cloid=...)`, and always reset
  `expires_after` to None in `finally` (a stale value would reject later cancels).
- **Outcomes**: FILLED, RESTING, REJECTED (envelope `status='err'`, `statuses[0].error`, or a 4xx ClientError other than
  408/499), UNKNOWN (everything else: timeout, 5xx, unreadable 200, unexpected statuses).
- **resolve()** by cloid: known -> oid, status, and filled size summed from `user_fills_by_time` rows with that oid.
  ABSENT only after two `unknownOid` answers at least 1 s apart, both later than expiry + 5 s. A failed read = UNKNOWN.
- Timed calls run in threads: `timeout=10` limits connect and gaps between bytes, not the total.
- Tests first: unreadable 200 -> UNKNOWN and one order call (**fails today**); one `unknownOid` before expiry is not ABSENT;
  expiry reset after success, rejection and exception; a null or foreign cloid is never ours; partial fill size by oid. Depends on: 1.1.
### 1.3 Entry: timeouts, threads, one shot
Files: HTL, OU (entry function), new `tests/test_entry_one_shot.py`; update `test_entry_kill_recovery.py`.
- Info/Exchange get `timeout=10`. All SDK calls of the loop, dedup, equity and leverage included, run in one 8-thread
  executor. Raise the dedup bound from 20 s to 30 s so two 10 s reads fit.
- `_entry_shot`, a plain `def` in one executor job: user_state flat read -> all_mids -> past-SL/TP check -> start limit
  (120 s since the pre-row, checked **right before the submit**) -> submit. It returns a result; all DB writes, mails and
  retries happen after it. The entry lock is released just before the job is queued, as today (HTL:1017-1019). This keeps
  "no await between flat read and IOC" (HTL:949-950). Latest landing 120 + 15 s, inside the 180 s busy window.
- Only REJECTED may retry (3 attempts). Each retry reruns the whole shot with the next sequence number.
- UNKNOWN is never re-sent. Poll orderStatus and user_state every second: filled -> bracket at once at the fill size;
  rejected, cancelled unfilled or ABSENT -> `_mark_not_entered`, delivery stays acknowledged (missed trade, Kraken's rule);
  still unknown at expiry + 10 s -> ENTRY_UNCONFIRMED / needs_recovery as today (HTL:1045-1065).
- A failed or zero `all_mids` = no entry, treated as a read failure (1.6). The fallback to the signal price goes.
- Tests first: a 5 s stalled user_state leaves a heartbeat coroutine ticking (**fails today**); AST: `_entry_shot` is not async
  and holds flat read, price check, limit, submit; timed-out-but-filled -> one order call + full bracket; timed-out-and-absent
  -> `not-entered`; a position that appears while queued -> no IOC; the kill matrix stays green with kills in the thread. Depends on: 1.2.
### 1.4 SL, TP and closes settle unknown outcomes
Files: OU, HTL (`_FillMeter`, `hl_close_with_verification`, `_close_share`), PG (`_place_leg`, `_place_sl`,
`_find_placed_sl`, `_place_tp`), new `tests/test_unknown_outcomes.py`.
- SL/TP: after UNKNOWN wait 1 s and resolve. Resting -> take that oid. `unknownOid` -> send the next sequence now, without
  waiting for expiry: a duplicate reduce-only stop is safer than a naked position. Resolution unreadable -> no re-send; an SL
  goes to `needs_recovery` + critical alarm, never a close while a stop may rest (rule already at PG:1006-1009).
- Superseded attempts: once their expiry + 5 s has passed, `cancel_by_cloid` each in the background. Failure = alarm.
- An `ok` with unexpected statuses is resolved the same way; the id `'unknown'` is no longer saved.
- Closes: one cloid per rung. UNKNOWN -> resolve and add the real fill to the meter before the next rung. An unresolved
  rung stops the ladder in every case and the job retries.
- ATTACK 1: before each rung is sent, its cloid and quantity are committed on the job (additive `close_jobs` columns
  `pending_cloid`, `pending_qty`; same boot rules as 3.1). A retry first resolves that cloid and adds its fill to
  `close_fill_qty`, in one transaction that clears the columns; while it is unresolved it sends nothing. Failing the
  commit = no order. Test: the rung fills, the reply is lost and orderStatus is down for the whole attempt, then the job
  retries twice -> the customer's own units are never sold and the fill is counted once; also with a kill after the send.
- Guardian: `_find_placed_sl` resolves by its own cloid, not by level and size. TP placement gets 3 attempts, as Kraken.
- Tests first: SL accepted-but-raised -> exactly one SL rests and its oid is on the row; share close whose first rung fills but
  raises never sells more than the share, and records `close_fill_qty > 0` so the label is TIME/LEADER (**both fail today**);
  filled-but-raised and flat -> ok, no EMERGENCY_CLOSE_FAILED; a customer stop appearing in the timeout is not adopted. Depends on: 1.3.
### 1.5 Clients, start-up, outages
Files: HTL, `balance_checker.py`, PG (`_exchange`, `_can_trade`), new `tests/test_clients_and_outage.py`.
(The monitor's half of these rules is built in 1.8.)
- Start-up retries client creation at 10, 20, 40 ... 300 s with one critical alarm an hour; the task never ends. Today both
  loop and monitor build Info in `__init__`, outside any retry (HTL:1875-1880, MON:838-845).
- Cache clients by (encrypted key, wallet). A change drops the old client and clears the guardian's one-hour block.
- Metadata: reload when missing and hourly. No entry when the coin or its `szDecimals` is unknown (today: silent 2).
- Database outage: back off to 300 s (Kraken HTL:2717-2725); one mail once it passes 5 min, not one per cycle.
- A distinct `CredentialError` for a missing or undecryptable key.
- Tests first: HL down for 3 builds -> the service ends up running; a renewed key is used on the next call (**both fail
  today**); missing metadata -> no order; 30 min database outage -> at most a few mails. Depends on: 1.4.
### 1.6 Entry rules at parity
Files: HTL, new `hold_guard.py` (byte-identical copy from Kraken; only its allowlist parser is used in this wave), new
`tests/test_entry_rules.py`.
- T1 path takes ADA/USDT only, refused before the claim (Kraken HTL:931-934).
- `ENTRY_USER_ALLOWLIST` checked before the claim. Key-life rule (section 1, item 6).
- Any pre-IOC READ failure (positions, orders, balance, mids, metadata) writes an error row and releases the delivery, one
  alarm per delivery; the 15 min age limit still applies. A real position, a resting order, a successful zero-equity read or
  an invalid signal stays terminal. Today a read error is terminal, but a dedup timeout releases (HTL:726-748, 836-847).
- Leverage: free = 0.95 x min(`withdrawable`, accountValue - totalMarginUsed) [A: testnet]; needed = ceil(notional / free);
  use max(signal, needed), capped at the coin's `maxLeverage`. Does not fit at the cap -> no entry, error row, alarm. Never
  shrink: Kraken does not shrink ADA either (Kraken HTL:1105-1128), and a smaller trade breaks the 2% risk match.
- `update_leverage` must answer `status='ok'`. Error or unknown -> no entry; the delivery is released, inside the 15 min.
- Read `userAbstraction` before sizing. Accepted modes = env `HL_ACCOUNT_MODES_ACCEPTED`, default
  `disabled` (ATTACK 5); `default` is added by the owner once testnet proves it. Every other or unknown value -> refuse with
  a clear alarm (owner decision 2); an unreadable reply releases the delivery. Test all five documented values.
- Pacing: `hl_rate` window + 40 above 1000 -> leave deliveries unclaimed until the next cycle.
- Tests first: BNB/BTC on the T1 path -> no order; one timed-out position read -> entered on the next poll, once; stop at 0.6%
  with signal 2x -> leverage raised and entered; `update_leverage` returns err -> no entry (**all fail today**); needs 14x with
  cap 10x -> refused; unified -> refused; user not listed -> no order, but their open row still gets its CLOSE; 60 pending
  users never pass 1200 weight in 60 s. Depends on: 1.5.
### 1.7 CLOSE jobs: retry and late sweep
Files: HTL, new `tests/test_close_retry_sweep.py`.
- Client build failure -> `pending` retry; only `CredentialError` -> `failed` + alarm. Today any exception ends the job
  (HTL:1516-1523). An exception inside a job also increments `attempts`.
- Port `SQL_LATE_CLOSE_SWEEP` (Kraken HTL:259-267) before the job query, in its own try, only with `CLOSE_JOBS_ENABLED` on.
- Tests first: network error twice -> pending, then closed; a CLOSE committed between the pre-row's `master_closes` read and
  its commit -> job next cycle (**both fail today**); the sweep twice adds one job; a done job never reopens. Depends on: 1.6.
### 1.8 Monitor: a close needs proof
Files: MON, new `tests/test_position_monitor.py`.
- SDK calls in the monitor's own 2-thread pool, `timeout=10`; start-up retry, cache key and mail rules as in 1.5.
- Validate with `coin_szi` (HTL:186-196). Any other shape = error: row and legs untouched. Match the row's coin only; drop
  the "any position" fallback (MON:370-376; Kraken MON:939-941).
- Flat needs a second good read at least 2 s later. Then re-read `exit_hint`, `close_fill_qty` and job state; a failed read
  or a running close defers to the next cycle (Kraken MON:1299-1320).
- Exit evidence = closing fills of the coin on the exit side after our entry (ATTACK 6: "after" = the time of the first fill
  of `entry_order_id` or its entry cloid, else the pre-row time; never `opened_at`, which SQL_PROMOTE and SQL_RECOVER
  move past an SL that already fired; test an SL that fills before promotion, once per path), in time order, up to the row's quantity (last
  one pro rata). Exit price = their weighted average; profit = their `closedPnl`. A customer closing by hand still counts.
- Fills unreadable -> the row stays `open`, retried each cycle, hourly alarm. Never `needs_review` for a read error.
- Fills readable but no closing fill -> keep checking; flat on every read for 10 min -> cancel legs, `needs_review`, critical.
- Leftover legs: `cancel_order_verified`; a failure raises an alarm, because that leg blocks later entries.
- Tests first: None, `{}`, `{'error':..}`, missing `assetPositions` -> row open, no cancel; ADA closed while BNB is open -> ADA
  recorded; only an entry fill exists -> nothing recorded, SL still rests (**all fail today**); flat then live -> open; fills
  down 3 ticks then back -> recorded once and leg cancelled; a later customer fill does not change our exit. Depends on: 1.1.
### 1.9 Record a close exactly once
Files: MON, `tests/test_position_monitor.py`, new `tests/test_monitor_sql_pg.py`.
- One transaction. First statement: `UPDATE open_positions SET status='closed' ... WHERE id=$1 AND status='open' RETURNING
  id`; no row -> write nothing. Then the trade, user totals, `billing_cycle_start`. `trade_id` derives from the row id, so
  the unique column (`trades.trade_id`) blocks a second record. Profit rounded to cents, as Kraken.
- entry == exit is recorded normally (MON:512-517 leaves the row open for good today). Missing entry price or size ->
  legs cancelled, `needs_review`, critical.
- A failed transaction leaves the row open, writes TRADE_CLOSE_RECORD_ERROR and retries. All status writes are conditional.
- The builder reads `trade_reconciliation.py` first (not reviewed, see section 13): its backfill must not add the same trade.
- Tests first: kill before and after every statement, rerun -> one trade, one profit increment; two monitors, one row -> one
  trade; entry == exit -> recorded, next entry allowed (**all fail today**). Postgres 17: rollback. Depends on: 1.8.
### 1.10 Monitor fill scan inside the rate budget
Files: MON, `hl_rate.py`, `tests/test_hl_rate.py`, `tests/test_position_monitor.py`.
- Today every user with a key costs at least 20 weight a minute (MON:262-264, 297-310, 786-795): 60 users reach HL's 1200.
- Scan only users with an active row or one closed in the last hour, every 5 min, `user_fills_by_time` from the last
  stored fill minus 60 s. It is an audit trail, not the billing source.
- `acquire_background` applies the guardian's 300 cap to **every** source today (`hl_rate.py` `_try_acquire`). Apply that cap
  only to source `guardian`; other sources get the 700 ceiling.
- Tests first: 100 users without rows -> zero scan weight; a monitor scan is not refused because the guardian used its 300
  (**both fail today**); no fill lost across two scans or a restart. Depends on: 1.9.
### 1.11 Setup proves the key; broadcast is one transaction
Files: FE, new `tests/test_setup_and_broadcast.py`.
- Accept only if the derived address is the main address, or `userRole` of the derived address is `agent` with
  `data.user` = the main address. Unreadable -> 503 "try again", nothing stored (today a failed read passes, FE:163-167).
- Refuse vault and sub-account addresses. Apply the account-mode rule of 1.6 with a plain customer message.
- Refuse a wallet CHANGE while the user has an `open` or `needs_recovery` row: the monitor would read the new, flat wallet.
  A key renewal for the
  same, already stored wallet is always stored once `userRole` proves the key, whatever the account mode (warning only,
  ATTACK 4): the mode blocks new entries and first-time or changed wallets. Test: unified account with an open row,
  same-wallet renewal -> 200 and the CLOSE signs with the new key.
- HL calls in a thread with `timeout=10`.
- `broadcast-signal`: signal and deliveries in one commit. Today a crash between the two commits (FE:381, 416) makes the
  retry a "duplicate" with no deliveries.
- `close_known_symbols()` always includes ADA/USDT **and BNB/USDT**; the env list can add, not remove.
- Tests first: another account's agent -> 400; HL down -> 503 and old credentials kept; different wallet with an open row ->
  refused; crash after the signal insert -> the retry delivers to everyone; BNB CLOSE accepted with `CLOSE_KNOWN_SYMBOLS`
  unset and set to ADA only (**all fail today**); BTC CLOSE still 422. Depends on: 1.1.
### 1.12 Recovery lane proves ownership by cloid
Files: PG, `tests/test_position_guardian.py`, new `tests/test_cloid_ownership.py`.
- `pending-entry` row: look up its three entry cloids. ATTACK 3, by status and filled
  size: every cloid ABSENT or known with zero fills, and the row older than 180 s -> `SQL_NOT_ENTERED`, position untouched.
  Exactly one with fills -> store its oid and run the net-size test on THAT oid's fills only, minus later exit fills. More
  than one with fills -> critical alarm, no action. Unreadable -> ROW_ENTRY_UNPROVEN, no action. A `pending-entry` row from
  a build without cloids keeps today's proof (ABSENT proves nothing there).
  This settles known limit 1 of the entry-recovery note.
- An unrecorded leg is adopted, replaced or cancelled only if its cloid names THIS row and leg; the cloid is read from the
  raw order row, else from `orderStatus` by oid (cached). Our own unrecorded legs join the `owned` set of the full pass.
- `_adopt_row_legs` matches on side, kind, level and size only today (PG:719-745). Fix it here, not in the shared modules.
- Old rows: recorded ids stay owned. Unrecorded legs without a cloid are left alone with an alarm.
- Tests first: customer opens the same coin and side by hand in the kill gap, with the IOC absent AND with it rejected unfilled -> row ends `not-entered`, position untouched, next
  entry allowed; customer's fixed-size stop at our exact level is neither adopted nor cancelled in all three modes (**both fail
  today**); a kill after the IOC and after each leg is restored. Depends on: 1.4, 1.5.
### 1.13 End the row when OUR share is closed (ATTACK 2)
Files: MON, HTL (`_close_finish` / DONE_ROW_SHARE_CLOSED), PG (reads only), new `tests/test_own_share_exit.py`.
- Today a row ends only when the coin is flat. If the customer holds extra units of the coin, our SL, TP or CLOSE can fill
  completely while the row stays `open`: nothing is recorded, every later entry is blocked, and in enforce the guardian
  would close or bracket the customer's own units.
- Proof that our share is closed: fills of our recorded SL / TP / close orders (by oid or cloid) reach the row quantity, or the
  job ended DONE_ROW_SHARE_CLOSED. Then record the trade from exactly those fills (1.9) and cancel our other leg by id, even
  though the coin is not flat.
- The guardian's expected size = row quantity - `close_fill_qty` - proven leg fills. A zero remainder = no action at all.
- Tests first: 1000 ours + 500 theirs; SL, TP and CLOSE exits, in shadow and enforce -> one trade recorded, their 500
  untouched, next entry decided by the normal rules; a partly filled TP leaves the right remainder protected.
  Depends on: 1.9, 1.12. **Must be live before enforce.**
## 4. Wave 2: guardian ready for enforce (one builder: all in PG)
### 2.1 Cadence and budget
- Tick every 120 s. Every tick: users with an `open` row. Every second tick: everyone (Kraken PG:73-75, 1290-1297). Skip the
  2-weight screen for rowed users (22 each). At the 300/min cap a tick holds about 26 rowed users; past that resume where it
  stopped and raise GUARDIAN_BUDGET, as now.
- Signal window: wait until it ends, not a further full interval (PG:1138-1145); at most one deferral in a row.
- Tests first: SL removed at t=0 -> wanted within 120 s; a signal at t=0 -> the pass runs at about 180 s (**fail today**);
  26 rowed users fit one tick; 40 resume without starving anyone. Depends on: 1.10, 1.13.
### 2.2 Alarms and stale plans
- Shadow: critical alarm on any wanted PLACE_SL or CLOSE, with codes missing / short / moved (today only when no exit stop
  exists at all, PG:968-975).
- Re-read the position right before PLACE_SL and PLACE_TP (weight 2): flat -> skip; unreadable -> place the SL anyway, skip
  the TP. A leg placed on a flat HL account blocks later entries.
- A failed leg cancel in `_recovery_flat` (PG:880-881, silent today) and before MARK_ROW_CLOSED_MANUAL -> critical
  GUARDIAN_RECOVERY_CANCEL_FAILED.
- New alarm-only check T1_ROW_PAST_MAX_HOLD: any open row older than 170 h with no
  `master_closes` row; once a day. The hold exclusion and its test belong to 3.5: `kind` does not exist yet (ATTACK 7).
- Tests first: short SL and moved SL in shadow -> critical mail; position closes between read and placement -> no order;
  failed cancel -> critical (**all fail today**); row at 171 h -> one alarm a day; 169 h or closed by the master -> none. The changed guardian SQL runs on Postgres 17 against the wave 2 schema. Depends on: 2.1. `GUARDIAN_MODE` stays `shadow`.
## 5. Wave 3: BNB hold
Starts after waves 1 and 2 are merged. Reference: Kraken `hold-1` (`hold_guard.py`, FE:606-746, HTL:215-330 and 1566-1790,
PG:1041-1090, MON:188-205 and 1284-1332). Port behaviour and tests; do not copy Kraken's separate entry function.
### 3.1 Migrations and models
Files: `main.py` (migration block), `follower_models.py`, `railway.json`, new `tests/test_hold_migrations.py`.
- Add as on Kraken: signals `strategy` (default `t1`), `hold_r_b`, `hold_n2`, `hold_leader_trade_id`, `hold_leader_entry_ms`;
  `signal_deliveries.offer_ms`; `open_positions.kind` (default `t1`); `follower_users.hold_enabled` (default true); tables
  `hold_offers`, `hold_sitouts`. `signals.take_profit` and `open_positions.target_tp` become nullable (NOT NULL today).
- Boot rules from Kraken's tests: check information_schema first, so a migrated DB runs no DDL; `lock_timeout` 5 s; 3 tries;
  a failed ORM-mapped column aborts the boot; a failed non-essential statement turns the hold off with an alarm. HL today
  prints the error and carries on (`main.py` T1 CLOSE block).
- Tests first: fresh DB gets everything; migrated DB zero DDL; each essential failure aborts. Postgres 17: old rows read as
  `t1`, a NULL `target_tp` row inserts, running twice is a no-op. Depends on: waves 1-2.
### 3.2 Sizing (`hl_hold_size.py`, new, pure, Decimal)
Files: `hl_hold_size.py`, new `tests/test_hl_hold_size.py`; `hold_guard.py` stays an unchanged copy, sha-checked, and its
`size_hold` is not used on HL (its 2.5% maintenance and 1.5x margin factor are Kraken rules).
- q = min(eq x r_b / (P - stop), eq x n2 / P) x `HOLD_SIZE_SCALE`, floored to `szDecimals`; P = HL mark. Refuse P <= stop x 1.01.
- Maintenance rate from the live margin tiers (5% for BNB under $3M, per the repo's October docs check); unreadable tiers =
  refuse. lev = min(10, coin max, tier max, floor(0.8 / (d + maintenance + 0.02))); under 1 = refuse.
- Caps as in the HL vault: 0.995 x first tier limit; 5% of 24 h volume (masters `venue_limits.py:124-138`), shared by all
  customers of one offer. Missing volume = no entry. Log every cut.
- Margin must fit free margin (1.6); else shrink (Kraken's hold rule); under one lot or $10 = skip.
- Two-stop check (cross margin): after BOTH stops are hit, equity >= 1.25 x total maintenance margin; else shrink, then
  skip. Unknown = no.
- Tests first: 5% stop -> 6x, 12% stop -> 4x; tier line; volume cap; any None/NaN refuses; property test: locked margin >= stop
  loss + maintenance; the two-stop check fails a thin account. Depends on: nothing in this wave.
### 3.3 Endpoint
Files: FE, new `tests/test_hold_endpoint.py`.
- `POST /api/broadcast-hold` as Kraken FE:606-746: 422 before any write; `HOLD_DISABLED` unless `HOLD_ENABLED=1` and
  `GUARDIAN_MODE=enforce`; one offer per (master_trade_id, offer_ms); refuse a closed trade, changed parameters, and a
  second id for the same Binance hold (409 + alarm). `HOLD_USER_ALLOWLIST` blank = nobody.
- Eligibility uses HL's markers: any row of this trade blocks unless `entry_order_id='not-entered'`.
- `/api/latest-signal` and the failed-signal retry handle strategy `t1` only.
- Tests first: Kraken's endpoint cases; a `pending-entry` closed row blocks a re-offer, a `not-entered` one does not; a hold is
  never returned by latest-signal or reset by retry-failed-signal. Depends on: 3.1.
### 3.4 Slots and one entry pipeline
Files: HTL, new `tests/test_hold_slots.py`, `tests/test_hold_entry.py`; extend the kill matrix and the Postgres file.
- Dedup and the flat read inside `_entry_shot` ignore only the user's single `open` row of the other kind: same coin, same side,
  venue size <= row + half a lot, and only that row's recorded order ids. Two such rows, a manual position or a foreign
  order still block. A `needs_recovery` row of either kind blocks both kinds.
- `_execute_trade_body` becomes one body driven by a small plan (kind, coin, levels, sizing, has_tp). ADA's recorded order of
  calls must not change.
- ADA poll takes only strategy `t1` (NULL = `t1`); `execute_trade` refuses a hold as a second lock.
- Hold claim: new SQL aged on `signal_deliveries.delivered_at` (15 min) plus the `offer_ms` freshness check; it also refuses
  a sit-out, a closed trade and the same Binance hold under another id.
- Order: checks -> claim -> dedup -> size -> `update_leverage` ok, cross -> pre-row (`kind='hold'`, `target_tp` NULL) -> shot
  -> SL -> promote. No TP. SL failure -> emergency close. Promotion failure -> keep the stop, the lane restores the row.
- An ADA entry beside an open hold must also pass the two-stop check, else ENTRY_MARGIN_STRESS (no entry, alarm).
- Per cycle: close jobs, then ADA, then holds; one entry per user. A hold failure never stops ADA or closes.
- Hold effective only with `GUARDIAN_MODE=enforce` and BNB in HL's metadata; else off, one alarm an hour.
- Hourly re-arm: a `failed` or `expired` job of an active hold row whose trade is in `master_closes` goes back to `pending`
  (attempts 0, fresh `created_at`), except a side mismatch; critical HOLD_CLOSE_NOT_DONE once a day.
- Tests first: a re-offer on a 5-day-old signal enters; ADA beside a hold enters; manual BNB on top of the hold blocks ADA; an
  `err` from `update_leverage` -> no entry; kill at every step of a hold -> stop + open row, or flat + ended row; a failed hold
  close is retried an hour later and closes; ADA-only users unchanged. Depends on: 3.1, 3.2.
### 3.5 Guardian by kind
Files: PG, new `tests/test_hold_guardian.py`.
- Read `op.kind`; T1_ROW_PAST_MAX_HOLD skips holds. A PG-only helper builds the hold's record with `tp=None` (`rec_from_row` unchanged; `bracket_guard.decide`
  already handles a missing TP level, bracket_guard.py:385). Skip every TP step for holds;
  TP_LEVEL_UNKNOWN is not alarmed for them.
- Lane: a covering stop restores the row to `open` in every mode. Naked: enforce re-places the stop at the live size;
  shadow/off closes, as Kraken's legacy rule.
- Full pass, enforce: re-place a missing, short or moved stop. A fresh mark at or below the stop -> reduce-only close.
  A failed placement on an OPEN hold = critical alarm and retry every pass, **not** ADA's close-after-3 (Kraken PG:1083-1086).
- A pending close job makes only that row's coin busy, so a stuck BNB close does not stop ADA repairs.
- An active hold row while the mode is not enforce -> critical alarm once an hour.
- Tests first: needs_recovery hold with a resting stop -> restored, no market order, in all modes (**today it would be closed**);
  stop deleted -> re-placed in enforce; duplicate stops -> one left; ADA and BNB side by side, one broken -> only that one
  touched; ADA guardian tests unchanged. Depends on: 3.1.
### 3.6 Monitor by kind
Files: MON, new `tests/test_hold_monitor.py`.
- Never read `target_tp` for a hold (MON:703 would raise). Label LEADER with a close fill; SL when exit <= stop x 1.02; else
  `needs_review`, no trade recorded (as Kraken). SL and `needs_review` write `hold_sitouts`. Legs cancelled once proven flat.
- Tests first: Kraken `test_hold_rows.py` exit cases; an ADA close recorded with BNB open and the reverse; a customer's later BNB
  buy is not the exit price. Depends on: 3.1.
### 3.7 Screens
Files: `admin_dashboard.py` (line 341 does `float(tp)` and would break the review page), `portfolio_api.py` and the `main.py`
dashboard if they read a TP or an exit type; new `tests/test_hold_ui.py`.
- Dashboard: while a BNB hold is open, a short plain warning about withdrawing (section 11). Test: shown with a hold row, absent
  without one.
- A NULL TP shows "-"; LEADER shows as an exit type. Render-test the dashboard f-string.
- Tests first: the review page and positions JSON render with a hold row. Depends on: 3.1.
### 3.8 End to end
Files: new `tests/test_hold_e2e.py`, `tools/chaos_follower.py`, runbook.
- Fake venue: offer -> entry -> ADA beside it -> ADA closes -> leader_exit -> flat, LEADER recorded, no leftover stop. Missed
  day -> re-offer -> late join. Stopped out -> no re-entry. New Binance hold -> enters.
- Runbook: pre-deploy SQL checks; DDL by hand in a quiet minute; no deploy or variable change 23:55-00:30Z or HH:58-HH:05;
  while a hold row is active no older image and no leaving enforce (this narrows CLAUDE.md gotcha 5): fix forward or close
  by the force file first.
- Depends on: 3.2-3.7.
## 6. Wave 4: signal sender (masters repo; may be built alongside waves 1-3)
A second, signal-only copy of the Kraken signal bot, sending to the HL follower. No change to signed files.
### 4.1 Deploy row and tool checks
Files: `deploy/t1_hosts.json`, `tools/t1_deploy.py` (`validate_config`, env preflight), `tests/test_t1_deploy.py`,
`tests/test_leader_deploy_tools.py`.
- Row `kraken-hl-signal`: screen `kraken-hl-signal`, **live_file `kraken_hl_signal.py`** (the tool finds processes by file name
  across the host, t1_deploy.py:951-955, 1439-1442), workdir `/root/kraken_rocket_hl`, **`env_source=env_file`** with its own
  mode-600 file, `FOLLOWER_API_URL` pinned in `extra_env` (applied last), guardian `enforce` (the tool allows no other value),
  `LEADER_FOLLOW=enforce`, `LEADER_FOLLOWERS_ACCEPT_LEADER_EXIT=1`, `LEADER_HOLD_RELAY=off`, `ROCKET_DISABLE_BROADCAST=1`,
  `start_verified=false`. The kraken-master row stays byte-identical.
- Why env_file: kraken-master takes URL and key from `.bashrc`. A copy that inherits them would send Kraken customers a second
  trade under a new id, which the duplicate check cannot catch (masters `kraken.py:3999`).
- New refusals: two rows on one host sharing a workdir or with matching process patterns; a `FOLLOWER_API_URL` override
  without env_file, with the Kraken follower's host, or with `LEADER_FOLLOW` other than enforce; `--mode shadow` (legacy algo).
- Tests first: one failing test per refusal; the launcher sources the file, then sets the HL URL; lock hashes unchanged.
### 4.2 First install
Files: new `tools/kraken_hl_signal_placeholder.py`, `docs/deploy/T1_RUNBOOK.md`, `tests/test_t1_deploy.py`.
- The tool refuses a folder whose live file is missing or already T1 (`NO_PRE_T1_POINT`, t1_deploy.py:1059-1066). Install a
  placeholder that prints a refusal and exits; it becomes the rollback point, so a rollback broadcasts nothing.
- Never copy `state/`, `logs/` or book files from `/root/kraken_rocket`.
- Tests first: rehearsal passes with the placeholder, fails with an empty folder or a copied T1 file. Depends on: 4.1.
### 4.3 Two-instance isolation
Files: new `tests/test_kraken_two_instances.py`. Test-only task; every line below is a test. Depends on: 4.2.
- Two copies, two workdirs, one read-only mirror, two fake followers: no shared written file, different trade ids, each posts
  only to its own URL. HALT, LEADER_FOLLOW_OFF, corrupt state or a full outbox in one leaves the other alone.
- `ROCKET_DISABLE_BROADCAST=1` -> gate, decisions and book run, zero POSTs. Observe with a leader trade open -> a POST happens
  (pins the fact). A venue that refuses all orders and cancels does not stop signals.
- First start while Binance is in ADA: no entry until the next trade.
### 4.4 Wire contract
Files: HL `tests/test_sender_contract.py` + captured payload fixtures. Depends on: 1.11; its hold case on 3.3.
- Payloads built by the real sender code are accepted by the real HL endpoints: entry, both close reasons, hold, repeats,
  wrong key 401, unset key 503.
## 7. What can run in parallel
| Lane (one builder at a time) | Files | Tasks in order |
|---|---|---|
| Start | requirements, fake venue, `hl_orders.py` | 1.1 -> 1.2 |
| A | HTL, OU, `balance_checker.py`; PG inside 1.4 and 1.5 | 1.3 -> 1.4 -> 1.5 -> 1.6 -> 1.7 |
| B | MON, `hl_rate.py` | 1.8 -> 1.9 -> 1.10 (starts after 1.1) |
| C | FE | 1.11 (starts after 1.1) |
| D | PG | 1.12 (after 1.5) -> 1.13 (after 1.7 and 1.10; also MON, HTL) -> 2.1 -> 2.2 |
| E | masters repo | 4.1 -> 4.2 -> 4.3 |

Wave 3: 3.1 and 3.2 together; then 3.3 (FE), 3.4 (HTL), 3.5 (PG), 3.6 (MON), 3.7 (screens) in parallel; then 3.8.
PG belongs to lane A until 1.5 is merged.

## 8. Checks
- **Every wave:** new tests seen failing first, then the full gate PASS once at the end; changed SQL on Postgres 17; two Opus
  reviews (money safety; parity against Kraken); no diff in the four shared files.
- **Wave 1 also:** the kill matrix with a fault at every venue call (raised-before, raised-after-accept, landed late, unreadable
  200, 429), alone and with a kill. Never: two entries for one delivery; an `open` row without a covering SL; a customer
  order cancelled or position closed; two trades for one row.
- **Wave 2 also:** the budget simulated at 2, 26 and 60 rowed users.
- **Wave 3 also:** the kill matrix for a hold, alone and beside ADA.
- **Wave 4 also:** masters strategy and twin lock hashes unchanged; deploy rehearsal PASS.
- **Testnet run 1 (before enforce; owner runs it)** proves: cloid lookup; `unknownOid` after expiry means never landed, clock
  skew included; status of a partly filled IOC; `userAbstraction` values; margin fields; an error from `update_leverage`; $10
  minimum on reduce-only orders. A failed proof keeps that feature off.
- **Testnet run 2 (before `HOLD_ENABLED`)**: ADA and BNB open together; CLOSE one, the other stays; stop deleted -> repaired;
  the customer's own orders present; kill at each step.

## 9. Go-live: each step needs the owner's own yes
1. Deploy waves 1-2, guardian `shadow`. First check: zero `open`/`needs_recovery` rows, zero pending close jobs, both
   agents off. Read both live accounts' account mode (read-only).
2. Rotate the HL signal key (the old one leaked in git history). Owner types it at the hidden prompt on both ends; it differs
   from the Kraken key; the old key must answer 401. **Before any account is active**, and never with a CLOSE pending (401 is
   a final reject).
3. Testnet run 1 (testnet accepts `default` as an account mode); owner sets `HL_ACCOUNT_MODES_ACCEPTED` for live from its
   result; then `GUARDIAN_MODE=enforce`.
4. Deploy wave 3, hold off. Then testnet run 2.
5. Install the sender in `--mode shadow-t1` for 24 h: memory, disk, the live Kraken bot's decision time, and its decisions
   against kraken-master. Stop if the live bot decides more than 5 s later or headroom drops under 600 MB; then use the HL host.
6. Sender `--mode live`, `LEADER_FOLLOW=enforce`, `ROCKET_DISABLE_BROADCAST=1`: decisions and leader exits run, nothing is sent.
7. Sender's book flat, all HL agents off: remove the disable flag. One real entry and its CLOSE must reach the HL database.
8. `ENTRY_USER_ALLOWLIST` = the owner's account; owner presses Start. One full ADA trade, entry to recorded exit.
9. Relay `observe`, then, while Binance has no BNB hold, relay `enforce` and `HOLD_ENABLED=1` for the owner's account. If a
   hold is open, customers join late at the next 00:00 UTC (the relay counts any 2xx, `HOLD_DISABLED` included, as sent:
   masters `kraken_hold_relay.py:387`).
10. Other customers: ADA first, then the hold, after telling them that a BNB stop-out costs about 8-10% of the account
    against 2% on ADA (figure from the Kraken-follows-Binance spec), and that withdrawing during a hold raises their risk.

Stop switches: sender `HALT_NEW_ENTRIES` (closes keep running), empty `ENTRY_USER_ALLOWLIST`, `HOLD_ENABLED=0`. Do not stop the
sender or leave enforce while followers hold a trade.

## 10. Known limits after this work
1. An entry POST that HL saved but answered late: no CLOSE ever follows. Covered by BROADCAST_FAILED (at once) and the
   170 h alarm, then a manual close; SL and TP stay on. Same on Kraken. Root fix = owner decision 4.
2. The two sender books are separate; in some hour one may trade and the other not.
3. Missed entries stay missed: proven never landed, or a signal older than 15 min. Partial IOC fills are not topped up.
4. A customer who stops out on HL's mark while Binance does not sits out the rest of that hold.
5. Profit is taken from HL's `closedPnl`; whether fees and funding are inside is unverified on both followers. Funding on a hold
   that runs for weeks can matter. Check before billing a hold.
6. A hold exit that is neither LEADER nor SL is not billed (as Kraken).
7. About 29 entries a minute fit HL's per-IP budget; larger customer counts spread over the 15 min window.
8. Alarm rows from the new sender still say `port=kraken` (signed constant); mails carry the row name.
9. Levels come from Binance prices, the same as the HL vault's; HL triggers on its own mark price.

Not part of this spec, worth its own yes: `POST /api/report-pnl` lets a customer's own key change their billing total, also
downwards (FE:886-954; Kraken has the route too); the Kraken gaps listed in the original plan.

## 11. Owner decisions (all four answered as recommended, 2026-12-22)
1. **BNB hold margin on HL: cross or isolated?** Recommended: **cross**, like the HL vault and ADA here, with the two-stop check.
   Cost: a violent gap through the BNB stop can also use the ADA trade's margin. Isolated (Kraken) limits that, but adds a
   liquidation price below the entry.
2. **Unified and portfolio-margin accounts: refuse or support now?** Recommended: **refuse with a clear message for now**, and
   add support after a testnet proof, before step 10. HL recommends unified to most users, so many customers may have it.
3. **Second signal bot on the Kraken host with its own read-only Kraken key?** Recommended: **yes to both.** The bot reads the
   same Kraken account, and its guardian could otherwise close or cancel things there twice.
4. **A small change to the signed `kraken.py`: after an entry POST with an unknown outcome, still send its CLOSE later?**
   Recommended: **yes, for both followers, before step 10.** An unmatched CLOSE does nothing.

**Hold size on a customer's deposit or withdrawal: no resizing** (owner chose B on 2026-12-22, after seeing that Binance and
the HL vault do resize while the Kraken follower does not). Customers are warned instead: a withdrawal during a hold keeps
the full position, so the stop costs a larger share of what is left; a deposit is used from the next hold on. The warning
text is part of 3.7 and must be shown before the hold is opened to other customers (go-live step 10).

## 12. Settled between the planners (short record)
- SL timeout: re-read open orders (money) or cloid lookup (gaps)? Cloid: a level match cannot tell a customer's stop from ours.
- Unreadable fills: `needs_review` after 10 min (gaps) or stay open (money)? Stay open; the 10 min rule is only for readable
  fills with no exit. `needs_review` is never billed and loses the row for CLOSE matching.
- Stop on a reviewed hold: leave (hold, Kraken) or cancel (gaps)? Cancel after proven flat (section 1, item 3).
- Start limit: first in the shot (gaps) or last? Last: two slow reads after it would have eaten the 180 s margin.
- ADA that does not fit at the cap: skip. Kraken's code settles it, no owner question needed.
- A failing stop on an open hold: Kraken's alarm-and-retry. Parity settles it.
- Dropped: auto-reattach of a rowless position that carries our id (its causes are removed by 1.8 and 1.12); acknowledging
  unexecuted deliveries on CLOSE (the pre-row already refuses a closed trade, HTL:1229); refusing a wallet used by two users;
  `extraAgents` expiry (not in the docs read); an ADD/TRIM relay.

## 13. Not verified
- Nothing was run. SDK facts are from GitHub master, not the deployed build; HL docs were read through a page summariser.
- A privacy hook refused a lead command naming `trade_reconciliation.py`, `main.py` and a test file; the read was not retried,
  so `trade_reconciliation.py` is unreviewed. HL `main.py` was seen only at lines 352-410 and in searches; Kraken's `main.py`
  not at all. HL `order_utils.py` opened normally with the Read tool.
- Live state (accounts, Railway variables, host memory and disk, the current HL follower address) comes from the plan or notes.
- Whether a read-only Kraken Futures key returns balance, positions and orders as the bot needs: step 5 proves it.
