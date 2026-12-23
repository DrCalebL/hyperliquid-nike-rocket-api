# BNB hold on the Hyperliquid follower: owner runbook

The hold copies the leader's BNB long onto customers. It has a stop and no take profit. It ends on the stop or
on the leader's close. It ships switched off.

## Switches (Railway variables)

| Variable | Meaning | Blank |
|---|---|---|
| `HOLD_ENABLED` | `1` turns new hold entries on | off |
| `GUARDIAN_MODE` | must be `enforce`, or nothing is entered | shadow |
| `HOLD_USER_ALLOWLIST` | user ids or e-mails, `*` = all | nobody |
| `ENTRY_USER_ALLOWLIST` | a hold needs this list too | nobody |
| `HOLD_SIZE_SCALE` | shrinks the size, never above 1 | 1 |
| `HOLD_SL_MATCH_PCT` | how close an exit must be to the stop to count as a stop-out | 0.02 |
| `HL_UNIFIED_HOLD` | `1` lets the hold enter unified accounts (see Unified accounts) | off |

Turning `HOLD_ENABLED` to `0` stops new entries only. Open holds keep their stop and still close.

## When you may not touch Railway

No deploy and no variable change:

- from 23:55 to 00:30 UTC
- from minute 58 of any hour to minute 05 of the next

## While a hold is open

- Do not deploy an older build. Old code does not know a hold and can sell it.
- Do not move `GUARDIAN_MODE` out of `enforce`. A lost stop would not be re-placed.
- This is stricter than the general "roll back with `GUARDIAN_MODE`" rule in `CLAUDE.md`.
- If something is wrong, fix forward. If you cannot, close every hold first with the force file, check they are
  closed (query 1 returns nothing), and only then roll back.

### Force close

Create a file named `LEADER_FORCE_CLOSE_<leader trade id>` in the master's work folder (a `/` in the id becomes
`_`). The master sends the close; it needs `LEADER_FOLLOWERS_ACCEPT_LEADER_EXIT=1` there. Touch the file again only
if you get `HOLD_RELAY_CLOSE_UNDELIVERED`. The leader trade id is the `leader_trade_id` column of query 1.

## Before the first deploy

1. `HOLD_ENABLED` is not set.
2. These two queries return nothing:

```sql
SELECT id, user_id, hl_coin, status, opened_at FROM open_positions WHERE status IN ('open', 'needs_recovery');
```

```sql
SELECT position_id, user_id, status, pending_cloid FROM close_jobs
WHERE status IN ('pending', 'deferred') OR pending_cloid IS NOT NULL;
```

3. This returns nothing (a date in the future once switched the safety checker off for that account):

```sql
SELECT id, user_id, acknowledged_at FROM signal_deliveries WHERE acknowledged_at > NOW() + INTERVAL '5 minutes';
```

4. Optional but safer: run the schema change by hand in a quiet minute, so the boot has nothing to do. Run each
   line by itself. If one says "lock timeout", run it again.

```sql
SET lock_timeout = '5s';
ALTER TABLE signals ADD COLUMN IF NOT EXISTS strategy VARCHAR(8) DEFAULT 't1';
ALTER TABLE signals ADD COLUMN IF NOT EXISTS hold_r_b DOUBLE PRECISION;
ALTER TABLE signals ADD COLUMN IF NOT EXISTS hold_n2 DOUBLE PRECISION;
ALTER TABLE signals ADD COLUMN IF NOT EXISTS hold_leader_trade_id VARCHAR(64);
ALTER TABLE signals ADD COLUMN IF NOT EXISTS hold_leader_entry_ms BIGINT;
ALTER TABLE signals ALTER COLUMN take_profit DROP NOT NULL;
ALTER TABLE signal_deliveries ADD COLUMN IF NOT EXISTS offer_ms BIGINT;
ALTER TABLE open_positions ADD COLUMN IF NOT EXISTS kind VARCHAR(8) DEFAULT 't1';
ALTER TABLE open_positions ADD COLUMN IF NOT EXISTS close_job_fill_qty NUMERIC;
ALTER TABLE open_positions ALTER COLUMN target_tp DROP NOT NULL;
ALTER TABLE follower_users ADD COLUMN IF NOT EXISTS hold_enabled BOOLEAN DEFAULT TRUE;
CREATE TABLE IF NOT EXISTS hold_offers (master_trade_id VARCHAR(32) NOT NULL, offer_ms BIGINT NOT NULL,
    offer_kind VARCHAR(8) NOT NULL, received_at TIMESTAMP NOT NULL DEFAULT NOW(),
    delivered INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (master_trade_id, offer_ms));
CREATE TABLE IF NOT EXISTS hold_sitouts (user_id INTEGER NOT NULL, master_trade_id VARCHAR(32) NOT NULL,
    reason VARCHAR(32) NOT NULL, created_at TIMESTAMP NOT NULL DEFAULT NOW(), PRIMARY KEY (user_id, master_trade_id));
```

5. Deploy. Check that the healthcheck passes, that only one container is left running, and that the log says
   `Trading loop alive` (the healthcheck alone does not prove trading runs).

## Turning it on

1. `GUARDIAN_MODE=enforce`, and check the log shows the guardian running.
2. `HOLD_USER_ALLOWLIST` = your own user only (it must also be on `ENTRY_USER_ALLOWLIST`).
3. `HOLD_ENABLED=1`.
4. After the first offer, run query 1 and look at the account: one BNB long, one stop, no take profit.

## Checks (read only)

**1. Open holds**

```sql
SELECT op.id, op.user_id, u.email, op.status, op.quantity, op.entry_fill_price, op.target_sl, op.sl_order_id,
       op.opened_at, s.master_trade_id, s.hold_leader_trade_id AS leader_trade_id
FROM open_positions op
JOIN follower_users u ON u.id = op.user_id
LEFT JOIN signals s ON s.id = op.signal_id
WHERE op.kind = 'hold' AND op.status IN ('open', 'needs_recovery')
ORDER BY op.opened_at;
```

A row that stays `needs_recovery` for more than a few minutes needs a look at the account.

**2. Close jobs with an order out**

```sql
SELECT cj.position_id, cj.user_id, cj.status, cj.attempts, cj.pending_cloid, cj.pending_qty, cj.last_error,
       cj.updated_at
FROM close_jobs cj WHERE cj.pending_cloid IS NOT NULL ORDER BY cj.updated_at;
```

**3. Hold closes not finished**

```sql
SELECT cj.position_id, cj.user_id, cj.status, cj.attempts, cj.last_error, cj.updated_at
FROM close_jobs cj JOIN open_positions op ON op.id = cj.position_id
WHERE op.kind = 'hold' AND op.status IN ('open', 'needs_recovery');
```

`failed` or `expired` jobs are tried again after one hour. A `FAIL_SIDE_MISMATCH` or `FAIL_SYMBOL_MISMATCH` job is
never tried again: close that hold by hand.

**4. Rows to check by hand**

```sql
SELECT id, user_id, hl_coin, quantity, opened_at FROM open_positions
WHERE kind = 'hold' AND status = 'needs_review' ORDER BY opened_at DESC;
```

The exit was neither at the stop nor the leader's close. Nothing was billed.

**5. Who sits out, and why**

```sql
SELECT user_id, master_trade_id, reason, created_at FROM hold_sitouts ORDER BY created_at DESC LIMIT 50;
```

**6. Hold alarms of the last day**

```sql
SELECT created_at, error_type, error_message FROM error_logs
WHERE (error_type LIKE '%HOLD%' OR error_type IN ('SALE_NOT_COUNTED', 'ENTRY_MARGIN_STRESS', 'GUARDIAN_SL_SEND_STUCK'))
  AND created_at > NOW() - INTERVAL '24 hours'
ORDER BY created_at DESC;
```

| Alarm | What to do |
|---|---|
| `GUARDIAN_HOLD_SL_REPLACE_FAILED` | A hold has no stop and the exchange refuses it. Check the account now. |
| `GUARDIAN_HOLD_ROW_NOT_ENFORCED` | Set `GUARDIAN_MODE=enforce`. |
| `HOLD_CLOSE_NOT_DONE` | The leader closed over an hour ago. Check the account and close by hand if needed. |
| `HOLD_ENTRY_STUCK` | One customer's entry has hung for 10 minutes. Check that account. If it says ALL places are stuck, ask Claude about a restart. |
| `HOLD_PACED_BY_WEIGHT` | Hyperliquid's request limit is slowing hold entries. Fine if short. |
| `HOLD_MARKET_MISSING` | BNB was not in Hyperliquid's market list, so nobody could enter. Tell Claude. |
| `HOLD_NO_EQUITY` | That customer's account is empty. Nothing to fix. |
| `HOLD_NOT_EFFECTIVE` | `HOLD_ENABLED` is on but the guardian is not in enforce. |
| `HOLD_MIGRATION_INCOMPLETE` | The hold switched itself off. Run the schema lines above, then redeploy. |
| `HOLD_DUPLICATE_LEADER_TRADE` | The master sent two ids for one trade. Check the master. |
| `HOLD_UNIFIED_OFF` | A unified customer got no hold because `HL_UNIFIED_HOLD` is off. A row only, no mail. |
| `HL_MODE_ENV_IGNORED` | `HL_ACCOUNT_MODES_ACCEPTED` holds a misspelled or unknown value. Fix it (see Unified accounts). |
| `ENTRY_SHARED_MARGIN` | A unified customer's USDC also backs another dex or order: that entry was skipped. Nothing to fix. |

## Unified accounts (built, off)

Nothing changes until `HL_ACCOUNT_MODES_ACCEPTED` names `unifiedAccount`. Before that, do checks C1-C8 and C10 of
`docs/superpowers/specs/2026-12-23-hl-unified-accounts-consensus.md` section 8, with testnet money only.
Do "One-time setup" below first. After C2, switch the account back to Unified before C3. After C5, cancel the resting
spot order before C6.

### Read one account (no key, no order)

It asks for the account's public address. Testnet:

```powershell
$env:ROCKET_TESTNET = "1"
```

```powershell
C:\Users\loopy\venvs\hl-testnet\Scripts\python.exe C:\Users\loopy\hl-entry-recovery\tools\check_unified.py
```

One of your own live accounts, for C10:

```powershell
C:\Users\loopy\venvs\hl-testnet\Scripts\python.exe C:\Users\loopy\hl-entry-recovery\tools\check_unified.py --mainnet
```

### C6: the testnet chaos run for unified

In one PowerShell window, do every step of "Testnet chaos run" below except its last command (the run itself). Then, in
the same window:

```powershell
$env:HL_ACCOUNT_MODES_ACCEPTED = "disabled,default,unifiedAccount"
```

```powershell
$env:HL_UNIFIED_HOLD = "1"
```

```powershell
C:\Users\loopy\venvs\hl-testnet\Scripts\python.exe C:\Users\loopy\hl-entry-recovery\tools\chaos_follower.py --cases a,b,c,d,e,f,g --runs 5 --i-accept-testnet-orders --expect-mode unifiedAccount
```

It first prints the account and its mode, and stops without any order if the mode is not `unifiedAccount`: switch the
testnet account to Unified in Hyperliquid, then run it again.

This is 35 runs, each watched for 60 seconds after the repair: at least 35 minutes, and more likely 1 to 2 hours.
To stop it, press Ctrl+C once and wait while it cleans up. Never close the window while it runs: orders and positions
would be left on the testnet account.

### Going live (Railway variables)

1. Deploy with the variables unchanged.
2. Pass the checks.
3. Put only your own account on `ENTRY_USER_ALLOWLIST`.
4. Set `HL_ACCOUNT_MODES_ACCEPTED` to exactly `disabled,unifiedAccount`. Use `disabled,default,unifiedAccount` only if
   check C2 showed that a never-switched account answers `default`.
5. Then others. `HL_UNIFIED_HOLD=1` only after C9 and a good ADA period.

**Never set `HL_ACCOUNT_MODES_ACCEPTED` to `unifiedAccount` alone.** The list replaces the default, so every Standard
customer would stop getting new trades. Commas only, exact capital letters; a misspelled name is ignored and reported as
`HL_MODE_ENV_IGNORED`.

To stop unified customers, take them off `ENTRY_USER_ALLOWLIST` (closes and stops go on). If that list is `*`, first
replace it with the named users you keep. Do **not** remove `unifiedAccount` from the variable while they are
customers: the hourly balance check would read about 0 and book a false withdrawal.

While a unified customer has USDC on hold, the hourly check records the balance but no deposit or withdrawal. Buying a
spot coin with USDC is recorded as a withdrawal (other coins do not count).

## One-time setup (for the two testnet tools)

```powershell
py -3.13 -m venv C:\Users\loopy\venvs\hl-testnet
```

```powershell
C:\Users\loopy\venvs\hl-testnet\Scripts\python.exe -m pip install hyperliquid-python-sdk==0.24.1 cryptography==41.0.7 aiohttp==3.14.5
```

## Testnet chaos run (before customers)

Testnet only, run by you. It places real testnet orders. The account must be flat, with no ADA or BNB orders.

Run these in PowerShell, one at a time, in the same window. Never use a live key or a live account here.

```powershell
$env:ROCKET_TESTNET = "1"
```

If this PC has live settings stored, clear them in this window only (the run refuses otherwise):

```powershell
$env:FOLLOWER_API_URL = $null
```

```powershell
$env:MASTER_API_KEY = $null
```

Your testnet MAIN account's public address (not the API wallet's address):

```powershell
$env:CHAOS_HL_TESTNET_ACCOUNT = Read-Host "Testnet MAIN account address (0x...)"
```

The testnet API-wallet key. Paste it at the hidden prompt, never into the command itself:

```powershell
$env:CHAOS_HL_TESTNET_PRIVATE_KEY = [System.Net.NetworkCredential]::new("", (Read-Host "Testnet API-wallet key" -AsSecureString)).Password
```

```powershell
C:\Users\loopy\venvs\hl-testnet\Scripts\python.exe C:\Users\loopy\hl-entry-recovery\tools\chaos_follower.py --cases a,b,c,d,e,f,g --runs 20 --i-accept-testnet-orders --expect-mode disabled
```

It first prints the account (shortened) and its mode: check the address, or press Ctrl+C. The mode must be `disabled`
(Hyperliquid calls it Standard); with any other mode it stops without any order. If it says `unifiedAccount` or
`default`, switch the testnet account to Standard in Hyperliquid and run the command again. If it still says `default`,
do not go on: tell Claude.

This is 140 runs, each watched for 60 seconds after the repair: well over 2 hours, likely several. Keep the PC awake.
To stop it, press Ctrl+C once and wait while it cleans up. Never close the window while it runs: orders and positions
would be left on the testnet account. When it has finished, close that PowerShell window: it forgets the key.

`f` cancels a hold's stop and expects it back. `g` closes a BNB hold beside an ADA trade and expects the ADA stop
and take profit untouched.
