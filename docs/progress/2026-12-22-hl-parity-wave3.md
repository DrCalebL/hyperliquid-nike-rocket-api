# 2026-12-22 - HL full parity, wave 3: the BNB hold (built, OFF, NOT live)

Plan: `docs/superpowers/plans/2026-12-22-hl-wave3-build-plan.md` (wins over spec section 5). Branch `claude/hl-entry-recovery`, code at
8f29bf1. Live is still 3b54841. Owner runbook: `docs/runbooks/HL_HOLD.md`. Continues `2026-12-22-hl-parity-wave2.md`.

**What changed**
- The four wave 2 leftovers: an entry-path sale is counted; TIME / LEADER only from the CLOSE job's own fills
  (`open_positions.close_job_fill_qty`, new); a CLOSE judges "already counted" by our entry's real fill; a hanging stop send is alarmed.
- The hold: schema, `POST /api/broadcast-hold`, sizing (`hl_hold_size.py`), one entry pipeline for both kinds, slots (ADA and BNB side by
  side), guardian and monitor by kind, sit-outs, hourly re-arm of a hold's CLOSE, the withdrawal warning, admin review of holds.
- After the reviews: one user's CLOSE jobs run in order; hold entries run in 4 background places no cycle waits for (`_hold_running`),
  ADA first, HL weight reserve 240; a queued hold blocks nothing of its user; post-entry statements are bounded; three alarms Kraken has.
- Older gaps closed on the way: a customer could move or future-date `acknowledged_at` (a future date switched the guardian off for that
  account); admin page text is escaped; the positions API selected three columns no model has.

**Checks**
- Full gate at 8f29bf1: 2304 tests, 0 failures, shared files sha-equal. Postgres 17.12: 45 of 45. Kill matrix: 74 points, alone and beside ADA.
- Reviews: plan attack (3 majors), money safety (2 majors), Kraken parity (no trading difference outside the approved ones), focused check
  of the fixes (2 majors), last check: no blocker or major. All majors fixed. Verdict: hold off / owner only / all customers = safe.

**First task of wave 4 (both minor)**
1. `_poll_holds` drops customers refused by `ENTRY_USER_ALLOWLIST` or the 30-day key rule before it fills places (each uses one of 4 starts a
   cycle; above about 360 such customers an offer could expire first).
2. A shorter limit (5 s) on the hold poll's pending read and metadata reload: a hung database delays the next CLOSE / ADA poll by up to 20 s.

**Known limits (accepted)**
- About 10 hold entries a minute fit HL's request limit, so about 150 customers per 15-minute offer; the rest join at the next daily offer.
- A hold sold more than 2% above its stop by hand or in an emergency ends in `needs_review`, unbilled. As Kraken.
- A very active customer in a weeks-long hold can become unreadable (over 10,000 fills): unbilled and alarmed; its CLOSE still works.
- The new healthcheck proves that the boot finished, not that trading runs: look for `Trading loop alive` after a deploy.
- If the database is unreachable at boot the service exits (it already did so in `init_db`); Railway's restart limit is unchecked.

**Unproven until testnet run 2:** HL's live BNB margin table and tick, the $10 minimum on a reduce-only stop, partly filled IOC status.
Nothing ran against Hyperliquid. Deploy conditions: runbook, "Before the first deploy".
