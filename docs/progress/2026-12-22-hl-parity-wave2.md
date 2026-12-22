# 2026-12-22 - HL full parity, wave 2: guardian ready for enforce (built, NOT live)

Spec: `docs/superpowers/specs/2026-12-22-hl-full-parity-spec.md` section 4. Branch `claude/hl-entry-recovery`, code at 11dbd86.
Live is still 3b54841, `GUARDIAN_MODE` stays `shadow`. Continues `2026-12-22-hl-parity-wave1.md`.

**What changed**
- The seven findings of the wave 1 final review are fixed.
- Pass: a tick every 120 s (was 240 s) for users with an open row, everyone every second tick. A signal defers a tick once, to
  the end of its 180 s window; a user who just entered is looked at the moment their own window ends.
- Alarms: shadow raises a critical alarm for a missing, short or moved SL; a failed leg cancel on a flat row; an open row older
  than 170 h with no CLOSE from the master (once a day); one coin whose size stays unreadable.
- The position is re-read right before an SL or TP is sent (flat: nothing; unreadable: the SL only).
- A reply with an entry nobody can read is never "flat" (`coin_entries`, `live_positions`, `coin_szi`).
- A guardian sale holds the user's in-flight token and is written to `close_fill_qty` before the token goes; an unproven or
  unwritten sale holds the row (`hold_sale`, in memory). So no second seller takes the customer's own units.
- Resizing our SL because our own TP part-filled is no longer churn (it market-closed a healthy trade after four fills).

**Checks**
- Full gate at 2727d09: 1773 tests, 0 failures, shared-file sha256 equal. Postgres 17: 30 of 30 at 1d8d91d (two new tests first failed on their own setup: a user without an e-mail).
- Capacity, simulated: 25 open-row users fit a tick. Worst gap with 0 / 300 other users: 25 -> 120 / 240 s, 26 -> 180 / 180,
  40 -> 240 / 240, 60 -> 300 / 360.
- Reviews: money safety and Kraken parity (4 majors, all fixed), then a focused check of the fixes: owner only SAFE, all
  customers SAFE with the notes below; no blocker, no major. Two commits were flagged by the automatic security review; fixed.

**First task of wave 3 (all minor; 1 must be done before other customers)**
1. HTL emergency close on the entry path: write the proven fill to `close_fill_qty`, `hold_sale` when unproven. Today a
   customer who buys the same coin by hand within seconds of it could have those units sold.
2. MON label: TIME / LEADER only from the CLOSE job's own fills (a guardian sale plus a hint gives the wrong label).
3. HTL `_close_counted` shortcut: use the `share_view` quantity, not the row's (an under-recorded entry leaves a rest unprotected).
4. PG blind stop: critical alarm when a send has been in flight for more than 60 s.

**Known limits (accepted)**
- A normal SL whose send is cut off by the lane stall can rest twice until the next lane tick cancels one.
- `unproven_sales` is lost on a restart.
- Testnet run 1 must show what orderStatus says for a partly filled IOC (`sz`): with 0 left, such a trade stays unreadable and
  unbilled.
