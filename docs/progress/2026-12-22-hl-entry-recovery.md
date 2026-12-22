# 2026-12-22: an HL entry survives a process kill at any line

Branch `claude/hl-entry-recovery`, base 605d753. Production: `hosted_trading_loop.py`, `position_guardian.py`
(0bb4eeb). No schema change, no dependency, no shared-file change, no `order_utils.py` change. Not pushed, not
deployed.

## Why
A kill between the IOC and the SL left a naked position with no row, which nothing ever repaired.

## What changed
- The acknowledgment is a claim: one delivery, one entry, across containers.
- One `needs_recovery` pre-row is committed before the IOC and later promoted; there is no second INSERT.
- Another active row releases the delivery ("not yet", retried until the signal is 15 minutes old); a row of the
  same signal is terminal.
- One user at a time from the acknowledgment to the IOC; the pre-row transaction is bounded at 20 s; the IOC must
  start within 120 s.
- Recovery lane: proves a pre-row's position from fills (net of exits) and adopts legs whose ids were never saved.

## Tests
`tests/test_entry_kill_recovery.py` (in the gate list): records a clean entry, then kills before and after every
venue call, DB statement, BEGIN and COMMIT, and runs a fresh guardian on the same DB and venue.
`tests/test_entry_sql_pg.py` (outside the gate, needs `TEST_DATABASE_URL`): written, **not run**. Run it once on a
throwaway Postgres before any push.

## OPEN BUG (the gate is red on purpose)
`test_position_growing_after_the_guardians_own_sl_never_restores_a_short_bracket`: the enforce lane places SL and TP
for 2000, the position then grows to 4000, ChurnGuard drops the new PLACE_SL (`GUARDIAN_CLASSIFIER_SUSPECT`, its own
last SL still rests), the plan is empty and `_invariant` restores the row to `open` with an SL covering half
(`GUARDIAN_RECOVERY_RESTORED`). Addendum A5 forbids that restore.

## Known limits
1. A customer who hand-opens the same coin and side, no larger than our size, within 180 s of a pre-row whose IOC
   was never sent (kill in that gap) cannot be told from our fill. Only a client order id would settle it.
2. 180 s is not a proven bound: the trading loop passes no request timeout. An overrun costs a trade; it does not
   leave a naked position.
3. A duplicate SL from a timed-out retry on a trade that ends up `open` is still untracked, as before.
4. Trades the lane closes get no `trades` row, as before.
5. A fill with a customer's own opening order mixed in is unproven: critical alarm, no action.
6. During the first deploy the old image still acknowledges unconditionally.
7. A master CLOSE received before the pre-row commits is still lost, as before. One received after it is deferred
   and runs once the row is promoted.

Not verified: live HL behaviour, the SDK source, real Postgres, the live DB schema and time zone, Railway overlap
length, production `GUARDIAN_MODE`.
