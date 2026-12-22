# 2026-12-22 - HL full parity, wave 1: today's code made safe (built, NOT live)

Spec: `docs/superpowers/specs/2026-12-22-hl-full-parity-spec.md` (tasks 1.1-1.13). Branch `claude/hl-entry-recovery`.
Live is still 3b54841. No HL customer is active.

**What changed**
- Every order carries a client order id; an unclear reply is looked up, never assumed (no double entry).
- Entry rules as Kraken: allowlist (blank = nobody), account mode, key life, free margin, retry of failed reads.
- Closes: the order is committed before it is sent; retries cannot oversell; a late CLOSE is swept up.
- Billing: one transaction per trade, from our own fills and prices only; needs two flat reads.
- Ownership by order id: customer orders are never adopted, replaced or cancelled.
- "Our share": one rule (`position_monitor.share_view`) for guardian, monitor and CLOSE job.
- Setup: the key is proven before it is stored; limits on repeated setups.

**Checks**
- Full gate: 1552 tests, 0 failures (599 before 2026-12-22). Postgres 17.12: 25/25, and the three new columns add twice.
- Twelve protections removed one at a time (two needed all their layers removed): a test failed each time.
- Random test: 300 seeds of our trades, customer trades and failed reads.
- Reviews: money safety, parity with Kraken, then a fresh review after each of two fix rounds (see the end).

**Known limits (accepted)**
- SL and TP are two separate resting orders. If one fills while reads are down, the other can still sell the
  customer's own units of that coin until reads are back.
- With unreadable fills the single emergency stop cannot see a partial exit of ours.
- When a customer closes part of our share by hand, the missing part is priced from their earliest sale.
- A customer who reopens exactly our size is noticed at the 10-minute recheck.
- A customer who holds the coin and revokes the key keeps that trade unbilled until it is cleared by hand (alarm).

**Before a deploy (each step needs the owner's yes)**
1. Zero `open` / `needs_recovery` rows and zero `pending` / `deferred` close jobs; note the SDK version live runs.
2. Set `ENTRY_USER_ALLOWLIST` (blank = nobody is entered) and leave `GUARDIAN_MODE=shadow`.
3. `HL_ACCOUNT_MODES_ACCEPTED`: only `disabled` until testnet run 1 proves `default`; other sign-ups get a 400.
4. Before a rollback: also resolve every close job with `pending_cloid` set.

**Follow-ups for the owner, not built**
- No backups on the HL customer database.
- Dashboard and setup links carry the customer's service key in the URL.
- Setup's unpaid-invoice message shows another customer's e-mail; setup restores a suspended customer's access.
- `POST /api/report-pnl` lets a customer change their billing total.
- Check whether the Kraken follower has the same gaps.
