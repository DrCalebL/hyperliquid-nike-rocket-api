# 2026-12-22: an HL entry survives a process kill at any line

Branch `claude/hl-entry-recovery`, base 605d753. Production: `hosted_trading_loop.py`, `position_guardian.py`
(0bb4eeb, then the addendum 2 rulings). No schema change, no dependency, no shared-file change, no `order_utils.py` change. Not pushed, not
deployed.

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

## Tests
`tests/test_entry_kill_recovery.py` (in the gate list): records a clean entry, then kills before and after every
venue call, DB statement, BEGIN and COMMIT, and runs a fresh guardian on the same DB and venue.
The gate pins a sha256 of every entry statement. `tests/test_entry_sql_pg.py` (outside the gate, needs
`TEST_DATABASE_URL`): written, **not run** (the pinned hashes are therefore not yet Postgres-checked). Run it once
on a throwaway Postgres before any push.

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

Not verified: live HL behaviour, the SDK source, real Postgres, the live DB schema and time zone, Railway overlap
length, production `GUARDIAN_MODE`.
