# HL full parity, stage 4 (signal sender), 2026-12-23. START HERE

All four stages are built on `claude/hl-entry-recovery`; `main` = live = 3b54841, unchanged. **Nothing of stages 1-4 is live.**

- The sender lives in massive-rocket-algos, branch `claude/hl-signal-sender`: read `docs/progress/2026-12-23-hl-signal-copy.md` there.
- Plan: `docs/superpowers/plans/2026-12-23-hl-wave4-build-plan.md`. It wins over spec section 6.
- This repo in stage 4: 852817d (refused customers take no hold place; the hold poll has a 5 s limit, so a frozen database cannot hold up ADA) and
  `tests/test_sender_contract.py` (the real sender's payloads through the real endpoints; the fixture is a byte copy, sha-pinned on both sides).
- Gate at e0cb5d6: 2328 tests, 0 failures. Postgres 17.12: 45 of 45.
- The HL follower's address is `hyperliquid-nike-rocket-api-production.up.railway.app`. `hyperliquid-rocket-api-production...` is the vault dashboard.

## Next: go-live, each step its own owner yes (spec section 9)
1. Deploy this branch, guardian `shadow`, hold off (blank allowlists = nobody trades). First check the live rows and both account modes.
2. New HL signal key, typed by the owner at a hidden prompt.
3. Testnet run 1, then `HL_ACCOUNT_MODES_ACCEPTED` and `GUARDIAN_MODE=enforce`.
4. Testnet run 2 (`docs/runbooks/HL_HOLD.md`).
5-7, 9. The sender: masters runbook 6f. Follower hold on BEFORE the relay goes to enforce.
8. The owner's own account, one full ADA trade.
10. Other customers, after: backups, owner decision 4 in `kraken.py`, unified accounts, the follow-ups below.

## Found, not fixed (owner told)
No backups of the HL customer database; dashboard links carry the service key; setup's unpaid-invoice message shows another customer's
e-mail; setup restores a suspended customer; `POST /api/report-pnl` lets a customer change their billing total. Kraken not checked for these.
