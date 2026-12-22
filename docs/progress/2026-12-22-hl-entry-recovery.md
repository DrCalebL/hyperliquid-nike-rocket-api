# 2026-12-22: an HL entry survives a process kill at any line

Branch `claude/hl-entry-recovery`, base 605d753. Production: `hosted_trading_loop.py`, `position_guardian.py`
(0bb4eeb, then the addendum 2 and 3 rulings). No schema change, no dependency, no shared-file change, no `order_utils.py` change. **LIVE since
2026-12-22 03:38 UTC** (owner "Go live"; main 3b54841, Railway deploy 36d9be05).

Deploy record: all masters flat; live DB had 0 `open`/`needs_recovery` rows, 0 pending close jobs; column types match the
models, time zone UTC; SQL tests 14 of 14 on Postgres 17.12 (live runs 17). The old trading loop ended 32 s before the new
one started. The entry path is NOT yet proven by a live trade: the last HL signal in the DB is from 2026-08-07, because
hl-vault does not broadcast and the HL agent is off by owner ruling. Watch the first signal if that changes.

## Required pre-deploy checks
Run both on the live database before this code is deployed.
- (a) Must return no rows. The recovery lane cannot end such a pair, and that user would get no entries:
  `SELECT user_id, COALESCE(hl_coin, split_part(symbol,'/',1)) AS coin, count(*) FROM open_positions
  WHERE status='needs_recovery' GROUP BY 1,2 HAVING count(*)>1`
- (b) List every `needs_recovery` row and resolve it first:
  `SELECT id, user_id, hl_coin, side, quantity, entry_order_id, sl_order_id, tp_order_id, opened_at FROM
  open_positions WHERE status='needs_recovery'`

With `CLOSE_JOBS_ENABLED=0` a user with a `pending` close job keeps the lane off their `needs_recovery` row, so such
a user also gets no new entries until the row is resolved by hand (adds to CLAUDE.md gotcha 5).

## Why
A kill between the IOC and the SL left a naked position with no row, which nothing ever repaired.

## What changed
- The acknowledgment is a claim: one delivery, one entry, across containers.
- One `needs_recovery` pre-row is committed before the IOC and later promoted; there is no second INSERT.
- Another active row releases the delivery ("not yet", retried until the signal is 15 minutes old); a row of the
  same signal is terminal.
- The claim also refuses a signal older than 15 minutes and a user with a `needs_recovery` row, so a waiting
  delivery never re-stamps `acknowledged_at`. Newest signal first.
- A trade already in `master_closes` is never entered. A venue price at or past the SL or TP is never entered.
- One user at a time from the acknowledgment to the IOC, released just before the first IOC. Claim, dedup and
  pre-row are bounded at 20 s by abandoning the task (`wait_for` would wait for a hung ROLLBACK); the IOC must
  start within 120 s.
- Recovery lane: proves a pre-row's position from fills (net of exits) and adopts legs whose ids were never saved.
- A row is not restored to `open` while the raw plan says the SL does not cover it. It stays `needs_recovery`
  with `RECOVERY_SL_UNCOVERED` until the churn window (30 min) passes and the SL is re-placed at full size.
- Shadow/off cancel duplicate legs before restoring. Where the recorded legs would not cover without the
  duplicate (a short recorded SL), nothing is cancelled and the row stays `needs_recovery`
  (`ROW_DUPLICATE_LEGS_NEEDED`).

### Addendum 3
- A bounded step that finished while the event loop was frozen is not a timeout. A dedup timeout releases the
  delivery, so it is retried within the 15 minutes; claim and pre-row timeouts do not release.
- The pre-row transaction sets `idle_in_transaction_session_timeout = '30s'` and `lock_timeout = '10s'` first.
- A user with a `needs_recovery` row is skipped by the poll before any in-flight token, lock or claim.
- A recorded leg id that is gone from the book, or too small while a duplicate covers, is replaced by the covering
  oid (`ROW_LEG_REPLACED`); the old leg, if it rests, is cancelled as the duplicate. This is the only case where a
  recorded leg id is replaced.

### After the final review (coordinator)
- The leg replacement also runs in enforce, and always before duplicates are cancelled in shadow/off: a customer's
  own whole-position stop made the bracket look covered, so our real SL was cancelled as the extra.
- A TP only replaces another at the position's exact size (what `bg.decide` accepts).
- The alarm for a failed claim, dedup or pre-row step mails first and bounds its own `error_logs` write: it used to
  wait for the same hung database.

## Tests
`tests/test_entry_kill_recovery.py` (in the gate list): records a clean entry, then kills before and after every
venue call, DB statement, BEGIN and COMMIT, and runs a fresh guardian on the same DB and venue.
The test where a half-size recorded SL sits beside a covering duplicate now expects the replacement and `open`
(it expected `needs_recovery` with nothing cancelled).
The gate pins a sha256 of every entry statement. `tests/test_entry_sql_pg.py` (outside the gate, needs
`TEST_DATABASE_URL`): **14 of 14 passed on 2026-12-22** on a throwaway Postgres 16.16 with asyncpg 0.29.0, at
b0bae2a; no SQL text has changed since (the hash test pins it). Run it again after any change to those statements.

## Known limits
1. A customer who hand-opens the same coin and side, no larger than our size, within 180 s of a pre-row whose IOC
   was never sent (kill in that gap) cannot be told from our fill. Only a client order id would settle it.
2. 180 s is not a proven bound: the trading loop passes no request timeout. An overrun costs a trade; it does not
   leave a naked position.
3. A duplicate SL from a timed-out retry on a trade the entry itself promotes to `open` is still untracked, as
   before (rows the recovery lane restores have their duplicates cancelled).
4. Trades the lane closes get no `trades` row, as before.
5. A fill with a customer's own opening order mixed in is unproven: critical alarm, no action.
6. During the first deploy the old image still acknowledges unconditionally.
7. A master CLOSE that commits in the instant between the pre-row transaction's `master_closes` read and its
   commit is still lost. An earlier one refuses the entry; a later one is deferred and runs after promotion.
8. A recorded leg that is full size but away from the row's level, beside a matching duplicate, is not replaced:
   nothing is cancelled and the row stays `needs_recovery` (`ROW_DUPLICATE_LEGS_NEEDED`).

   Enforce replaces it.
9. A database that stays hung mails one alarm per retry (about every 30 s) until the signal is 15 minutes old.
10. FIXED on the branch after the deploy (not live yet): a customer's own whole-position stop at the row's level
   counted as cover, so the lane could cancel ours as duplicates. Shadow/off now cancel an SL duplicate only when the
   recorded SL itself rests at the level at full size, else `ROW_DUPLICATE_LEGS_NEEDED` and nothing is cancelled. An
   SL id gone from the book takes the largest duplicate. Enforce also replaces a recorded leg away from the level
   before the shared rules run. 700 random books: our full-size stop lost 3 times before, 0 after; shadow rows left
   for a manual check 2 before, 6 after (deliberate). With no stop of ours at the level the row can still be restored
   on the customer's stop alone.

Production ran `GUARDIAN_MODE=shadow` on 2026-12-22 (startup log).

Not verified: live HL behaviour, the SDK source, the live DB schema and time zone, Railway overlap length.
