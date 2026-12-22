# HL follower: full parity with the Kraken follower and the Binance algo

**Superseded by `2026-12-22-hl-full-parity-spec.md`** (six-agent Opus check). Kept for the Kraken list at the end.

Owner 2026-12-22: Kraken follower = gold standard, "parity in function, with CEX specific differences", "both must have
parity in algo with binance algo", "Build full parity". Status: PLAN, waiting for the owner's OK. Base: branch
`claude/hl-entry-recovery` (486dbd7 + docs). Everything ships switched off; each go-live step needs its own yes.
Audited statically at Kraken 872fa7c and HL 4fdc428. (L) = the lead read the code and agrees; (R) = reviewer's claim, the
builder confirms it with a failing test before fixing.

## Facts (22 Dec, live)
2 accounts, both `agent_active=false`, 1 wallet, 0 open rows; last signal 2026-08-07. hl-agent runs nowhere.
kraken-master is signal-only, LEADER_FOLLOW and LEADER_HOLD_RELAY = enforce.

## Wave 1: gaps in what exists
Money first:
1. (L) No HTTP timeout on the trading loop's Info / Exchange, on the shared event loop: one stalled call freezes entries,
   closes and the guardian. Pass 10 s; a timed-out order is an unknown outcome, never a rejection.
2. (L) Monitor: any unreadable position reply counts as "closed" (row -> needs_review or a phantom trade, then a leg
   cancel). Validate the shape and need a second flat read.
3. (L) Recording a closed trade is several separate writes: a kill between them records and bills it twice. One
   transaction, row close conditional on `status='open'`.
4. (L) A position in any other coin hides an ADA exit. Match the coin only.
5. (L) entry == exit leaves the row `open` for good, and on HL that blocks every later entry. Record it.
6. (L) The loop dies for good when Hyperliquid is down at start-up. Retry with backoff + alarm.
7. (L) A renewed wallet key is ignored until a restart. Cache by encrypted key + wallet.
8. (R) A failed client build ends a master CLOSE job as `failed`. Retry unless decryption failed.
9. (R) The guardian can adopt or cancel a customer's own fixed-size order at our price. Send a client order id (cloid) on
   entry, SL and TP; only adopt / cancel legs that carry ours or are recorded. Also settles known limit 1.
10. (R) No sweep for an entry that races a CLOSE. Port Kraken's.
Then: (R) leverage raised to fit margin, capped at the coin's max; failed balance reads leave an error row and release the
delivery; setup proves the key may trade for the account; ADA-only allowlist on the T1 path; metadata reload, no entry
without it; database-outage mail limit; exit label deferral; silent recovery-cancel failure alarm; TP placement retries.
`order_utils.py` is not compared yet: the privacy hook refused the reviewer. Compare it only in a way the hook or the owner
allows.

## Wave 2: guardian ready for enforce
Rowed users checked every 120 s where the shared read budget allows; a recent signal delays the pass only until its window
ends (not a further full interval); critical alarm when a short or moved SL is wanted. Mode stays `shadow`.
**Kept different on purpose:** a naked position with no row is alarmed, not closed (Kraken closes it, including a
customer's own manual trade).

## Wave 3: BNB hold in the HL follower
Port of Kraken's `hold-1` contract: `POST /api/broadcast-hold`, `hold_guard.py`, additive migrations, one slot per strategy,
stop-only hold rows, atomic claim, needs_recovery row before the entry, late-close job, re-offers, duplicate-leader refusal,
`HOLD_ENABLED=0`, `HOLD_USER_ALLOWLIST` blank = nobody, only effective with `GUARDIAN_MODE=enforce`.
HL-specific, from the HL vault hold: IOC at a guarded price, size to 3 decimals, 5-significant-figure prices, mark-price
stop, tiered maintenance margin, max leverage by tier, free margin from the perp account, the coin's own HL limits.
Shared account: ADA and BNB share margin, so leverage and margin checks count both.
Same scope as Kraken: entry size only. Binance's later ADDs and TRIMs are NOT copied by either follower.

## Wave 4: signal sender
A second, signal-only instance of the existing Kraken signal bot in its own folder on the Kraken host, with
`FOLLOWER_API_URL` = the HL follower. Same decisions, Binance entry gate, leader exits and hold relay; own book, state and
outbox. Expected: no change to signed files, the live Kraken bot or its followers. Host: 1 CPU, about 1 GB free, 200 MB used
per copy, disk 79%.
To prove before building: one mirror read by two bots; deploy tool row and gates accept a second instance; alarms and mails
are told apart; price levels from Kraken versus HL's mark; restart windows.
The HL signal key is new (the old one leaked in git history); the owner enters it at the hidden prompt on both ends.

## Checks for every wave
Failing test first; full gate; real Postgres 17 for new SQL; two Opus reviews (money safety, parity against Kraken); the
crash tests (kill at every step) extended to the hold. Then one testnet run of `tools/chaos_follower.py` before enforce.

## Go-live, one yes each, in this order
1. Waves 1-2 deployed, guardian still `shadow`. 2. Testnet run, then `GUARDIAN_MODE=enforce`. 3. Wave 3 deployed, hold off.
4. Sender in `observe`, then `enforce`, with the owner's own account active only. 5. `HOLD_ENABLED=1` for the owner's account.
6. Other customers.

## Kraken follower: where HL is ahead (not in this plan, needs its own yes)
No row before an ADA entry (a kill can leave a naked position until the scan closes it, or a protected one no CLOSE can
match); no check that price is already past SL / TP; SL placement timeout can leave duplicate stops; a partly filled
recovery close can count as closed; cached keys until restart; the same entry == exit stuck row.
