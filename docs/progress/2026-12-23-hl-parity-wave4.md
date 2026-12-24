# HL full parity, stage 4 (signal sender), 2026-12-23. START HERE

**Out of date since 2026-12-24: read `2026-12-24-live.md` first (stages 1-4 are live, trading off).** Was: live `main` = 65817c4
(3b54841 + the admin/dashboard page hotfix of 2026-12-23), merged into this branch.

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

## State after 2026-12-23 (all on branches, everything reviewed by Opus and gated)
| Repo | Branch | What | Waits for |
|---|---|---|---|
| this one | `claude/hl-entry-recovery` | parity 1-4, account/billing/pages, unified accounts (off), wallet-change race | go-live step 1 |
| kraken-nike-rocket-api | `claude/account-billing` | part 1: account, billing, pages | owner yes; `COINBASE_WEBHOOK_SECRET` must be set first (names only) |
| kraken-nike-rocket-api | `claude/kraken-renewed-key` | part 2 (contains part 1): renewed key used at once, which Kraken account is it | own owner yes, no trade open |
| massive-rocket-algos | `main` 948c61dc | lost-close + damaged trade-file fixes | owner yes to deploy `kraken-master`; then the same file fix on binance1, hl-vault, holds |
| massive-rocket-algos | `claude/hl-signal-sender` | the signal copy, gate 7637 pass | go-live steps 5-9 |

Kraken's live tables were read on 12-23: every column the new SQL uses exists, no CHECK constraint, nobody has access off.

## Still open
- No scheduled backups on EITHER customer database (Railway, both `backupSchedules: []`). Asked on 12-23; needs the owner's yes.
- Coinbase Commerce closed on 2026-03-31 (its help page): invoices will fail, profit stays on record. The owner picks a new provider.
- One Kraken customer paused since January over a $1.77 invoice that can no longer be paid: waive it once part 1 is live.
- Accepted: keys in old mails and logs stay valid (no way to replace a key yet); in the 7 days before the due date a wallet can still be changed.
- Final gate at 06c278b: 2681 tests, 0 failures. Postgres 17.12 at f2ca0c8: 54 of 54 (no SQL changed after it). Pages checked in a real browser, desktop and phone.
