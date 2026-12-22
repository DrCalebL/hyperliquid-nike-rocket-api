# HL wave 3 (BNB hold) build plan, 2026-12-22

Merged from four planners, checked against HEAD 29b53e0. Parent spec: `docs/superpowers/specs/2026-12-22-hl-full-parity-spec.md`
section 5. Where this plan differs from section 5, this plan wins (section 5 predates waves 1 and 2).
Names: HTL = `hosted_trading_loop.py`, MON = `position_monitor.py`, PG = `position_guardian.py`, FE = `follower_endpoints.py`.
"Kraken" = `C:/Users/loopy/kraken-nike-rocket-api` (read only). Builder rules: `gate_logs/builder_rules.md`.
A separate Opus attack found 3 major and 4 minor gaps; the lead checked them in the code and all are in the text below (marked ATTACK n).
Everything ships switched off. Never edit `bracket_guard`, `follower_guard`, `signal_guard`, `close_guard`, `hold_guard`.
Safe direction, always: no second entry, no open position without our stop, never a customer's own order or coin, never billed twice.

## 1. Corrections to the spec

| # | Spec text | What the code says | Rule used here |
|---|---|---|---|
| 1 | 3.6 "MON:703 would raise" on a NULL TP | MON:934-935 returns `UNKNOWN`; MON:1009-1012 then records and **bills** it | Label a hold before `_clear_legs` in both callers (MON:993, 1104). No label = review, no trade |
| 2 | 3.5 "today it would be closed" | PG:1472-1475 already restores a row whose **recorded** SL rests. An unrecorded stop is not adopted while `rec` is None (PG:1389-1390), so the hold is sold (PG:1489) | The failing test uses `sl_order_id=None` and a resting stop whose cloid names the row |
| 3 | 3.5 a record with `tp=None` is enough | PG:1438 `abs(level)` raises on None; PG:1572-1574 compares a trigger with None; PG:1473 alarms TP_MISSING; `decide` adds TP_LEVEL_UNKNOWN | Skip the TP tuple and these alarms for a hold (T8) |
| 4 | 3.5 "not close-after-3" names one path | Two paths sell: PG:1799-1800, and ChurnGuard's `SL_UNMAINTAINABLE` (PG:1713) after 3 repairs in 30 min | Both are alarm + retry on an `open` hold |
| 5 | 3.5 "a fresh mark" | Cached marks up to 120 s old count (PG:134, 1665) | Re-read before a hold is sold by price |
| 6 | 3.5 "a pending job makes only its coin busy" | A waiting job is already not busy; `pending_cloid`, running, and done under 180 s block the whole user (PG:187-193) | Only the job part becomes per coin; in-flight token and 180 s acknowledgment stay per user |
| 7 | (missing) | PG:993, PG:999 and HTL:2308 need SL **and** TP as proof that nothing filled. A hold never passes: fills read every pass, and its CLOSE never runs while fills are unreadable | For a hold the SL alone, at full size, is the proof |
| 8 | (missing) | `SQL_PRE_ROW_TIME` takes `MIN(acknowledged_at)` (MON:86-88). Re-offers reuse the signal, so an old refused delivery moves the anchor back by days and the customer's own sales could count as our exit | `MAX`. The pre-row stamps its own delivery last (HTL:226-228, 1685) |
| 9 | 3.4 "except a side mismatch" | `last_error` holds only `venue side ...` (HTL:2390-2393); NULL means "attempt running" (PG:191) | Store `FAIL_SIDE_MISMATCH: ...`; the re-arm sets `last_error='re-armed'` |
| 10 | 3.4 "one entry per user" | Kraken's `seen` filter would let an unclaimable ADA delivery starve the holds | Skip only users whose ADA delivery was **claimed** this cycle |
| 11 | 3.4 order "ADA, then holds" | `poll_and_execute` returns when no ADA signal is pending (HTL:2545) | The hold leg runs anyway |
| 12 | 3.3 parity with Kraken on an integrity error | Kraken FE:737-740 always answers "duplicate", which the relay counts as sent | "Duplicate" only if that exact offer is stored; else 500 |
| 13 | 3.3 latest-signal "leak" only | FE:606-609 also **acknowledges** a delivery whose signal is over 15 min old: a customer's poll would destroy a re-offer | Filter on strategy before that code |
| 14 | 3.1 "a migrated DB runs no DDL" | main.py:233-340 and 5449-5475 run DDL on every start | The zero-DDL promise covers the hold migration only |
| 15 | 3.1 "as the T1 CLOSE block" | main.py:229-434 ends in `except Exception: print`; an early failure skips all that follows | Own connection, after that try block |
| 16 | 3.1 Kraken models | Python-side `default` only: raw inserts (FE:78-83) on a fresh database store NULL | `server_default` too; every reader uses `COALESCE(x,'t1')` |
| 17 | 3.7 "line 341" | Now admin_dashboard.py:343 and 357. The error is caught and returns `[]`: one hold row hides **every** review row. A NULL entry price does the same | NULL-safe values, one try per row |
| 18 | 3.7 exit type LEADER on a screen | No screen reads `exit_type` | Dropped |
| 19 | 3.7 positions JSON | main.py:1502-1511 selects `filled_quantity`, `avg_entry_price`, `fill_count`: in no model or migration here | Stop selecting them; keep the JSON keys |
| 20 | 3.2 margin tiers | The masters' `table_for` falls back to one tier when the table id is not found | Present but not found = refuse (exception: ids under 50, assumed from the HL docs) |

**One coin's CLOSE cannot touch the other** (checked): the job is keyed by position, the coin comes from the row (HTL:2118, 2135),
reads use `coin_szi(coin)`, cancels use coin + id. `share_view` filters by coin throughout. No change.

## 2. Shared contract (fixed: builders code against this, not against each other)

### 2.1 Columns and tables
| Object | Type | Notes |
|---|---|---|
| `signals.take_profit` | FLOAT, now nullable | |
| `signals.strategy` | VARCHAR(8) DEFAULT 't1' | essential |
| `signals.hold_r_b`, `hold_n2` | DOUBLE PRECISION | essential |
| `signals.hold_leader_trade_id` | VARCHAR(64) | essential |
| `signals.hold_leader_entry_ms` | BIGINT | essential |
| `signal_deliveries.offer_ms` | BIGINT | essential |
| `open_positions.kind` | VARCHAR(8) DEFAULT 't1' | essential |
| `open_positions.target_tp` | FLOAT, now nullable | |
| `open_positions.close_job_fill_qty` | NUMERIC NULL | **new, not in the spec**; essential. What the CLOSE job itself sold; `close_fill_qty` stays the total of all counted sales |
| `follower_users.hold_enabled` | BOOLEAN DEFAULT TRUE | essential |
| `hold_offers` | PK (`master_trade_id` VARCHAR(32), `offer_ms` BIGINT), `offer_kind` VARCHAR(8) NOT NULL, `received_at` TIMESTAMP NOT NULL DEFAULT NOW(), `delivered` INTEGER NOT NULL DEFAULT 0 | no foreign keys |
| `hold_sitouts` | PK (`user_id` INTEGER, `master_trade_id` VARCHAR(32)), `reason` VARCHAR(32) NOT NULL, `created_at` TIMESTAMP NOT NULL DEFAULT NOW() | no foreign keys |

Sit-out reasons: `STOPPED_OUT`, `NEEDS_REVIEW`, `REVIEW_DELETED`. A row "never entered" is exactly
`status='closed_manual' AND entry_order_id='not-entered'` (HTL:237, PG:241). PG `_end_flat_row` ends a row
without the marker; for a hold T8 (ATTACK 3) writes it when proven.

### 2.2 Functions other files call
```
config.hold_switch() -> {'requested': bool, 'enforce': bool, 'effective': bool}      # T0; read on every call, never cached
    requested = HOLD_ENABLED in 1/true/yes/on; enforce = follower_guard.guardian_mode(('off','shadow','enforce')) == 'enforce'
    effective = both. Anything unreadable = False (safe: no entry). Import follower_guard inside the function.
hl_hold_size.size(...), two_stop_ok(...), coin_tiers(...), Leg, HoldSize                 # T5
position_monitor.is_hold(row) -> bool                                                   # T2; PG imports it
position_monitor.hold_exit_type(position, hint, exit_price) -> 'LEADER' | 'SL' | None   # T9
```
### 2.3 Environment
| Name | Meaning | Blank |
|---|---|---|
| `HOLD_ENABLED` | service switch | off |
| `HOLD_USER_ALLOWLIST` | who may get a hold | nobody |
| `ENTRY_USER_ALLOWLIST` | also needed for a hold | nobody |
| `HOLD_SIZE_SCALE` | `hold_guard.size_scale()`, capped at 1 | 1 (unreadable = 0 = no entry) |
| `HOLD_MAX_RISK_PCT` | payload check in `hold_guard` | 0.15 |
| `HOLD_SL_MATCH_PCT` | SL label tolerance, 0 < x < 0.5 | 0.02 (unreadable = no label = review) |

`HOLD_MM` and `HOLD_FUNDING_ALLOW` are not used on HL.

### 2.4 Alarm codes (names as stored in `error_logs`)
- Entry: `HOLD_MARK_NEAR_STOP`, `HOLD_STOP_TOO_WIDE`, `HOLD_VOLUME_CAP`, `HOLD_MARGIN_SKIP`, `HOLD_MARGIN_STRESS`, `HOLD_SIZE_ZERO`,
  `HOLD_INPUT_UNREADABLE` (released, retried), `HOLD_NOT_EFFECTIVE` (critical, hourly), `ENTRY_MARGIN_STRESS` (ADA beside a hold).
- CLOSE: `FAIL_SYMBOL_MISMATCH` (in `last_error`), `HOLD_CLOSE_NOT_DONE` (critical, daily), `SALE_NOT_COUNTED` (critical).
- Endpoint: `HOLD_DUPLICATE_LEADER_TRADE`. Boot: `HOLD_MIGRATION_ESSENTIAL_FAILED`, `HOLD_MIGRATION_INCOMPLETE`. Monitor: `HOLD_SITOUT_FAILED`.
- Guardian (prefix added by `_alarm`): `GUARDIAN_HOLD_SL_REPLACE_FAILED`, `GUARDIAN_HOLD_ROW_NOT_ENFORCED`, `GUARDIAN_SL_SEND_STUCK`.

### 2.5 New and changed SQL (text is binding; T0 writes the fake handlers from it)
```sql
-- HTL ------------------------------------------------------------------------------------------------
SQL_ENTRY_SOLD   /* hle:entry_sold */ UPDATE open_positions SET close_fill_qty = GREATEST(COALESCE(close_fill_qty, 0), $2)
                 WHERE id = $1                                              -- $2 Decimal, absolute: a retry never adds twice
SQL_CLOSE_FILL   /* t1c:fill */ UPDATE open_positions SET close_fill_qty = COALESCE(close_fill_qty, 0) + $2,
                 close_job_fill_qty = COALESCE(close_job_fill_qty, 0) + $2 WHERE id = $1
SQL_OTHER_SLOT   /* hle:other_slot */ SELECT id, hl_coin, symbol, side, quantity, close_fill_qty, target_sl, tp_order_id,
                 sl_order_id FROM open_positions WHERE user_id = $1 AND status = 'open' AND COALESCE(kind, 't1') <> $2

HOLD_OFFER_LIVE  = -- one Python constant, used by BOTH statements below (aliases sd, s), so a refused offer never loops
   s.strategy = 'hold' AND sd.acknowledged = false AND COALESCE(sd.failed, false) = false
   AND sd.delivered_at > NOW() - INTERVAL '15 minutes'
   AND sd.offer_ms BETWEEN EXTRACT(EPOCH FROM NOW()) * 1000 - 900000 AND EXTRACT(EPOCH FROM NOW()) * 1000 + 300000
   AND NOT EXISTS (SELECT 1 FROM master_closes mc WHERE mc.master_trade_id = s.master_trade_id)
   AND NOT EXISTS (SELECT 1 FROM hold_sitouts h WHERE h.user_id = sd.user_id AND h.master_trade_id = s.master_trade_id)
   AND NOT EXISTS (SELECT 1 FROM open_positions op JOIN signals x ON x.id = op.signal_id WHERE op.user_id = sd.user_id
       AND x.hold_leader_trade_id = s.hold_leader_trade_id AND op.entry_order_id <> 'not-entered')
SQL_PENDING_HOLDS /* hle:pending_holds */ SELECT <the columns of get_pending_signals_batched>, sd.offer_ms, s.strategy,
                 s.master_trade_id, s.hold_r_b, s.hold_n2, sd.delivered_at AS signal_created_at, <waiting_row_id as today>
                 FROM follower_users u JOIN signal_deliveries sd ON sd.user_id = u.id JOIN signals s ON sd.signal_id = s.id
                 WHERE <the agent / credentials / access / invoice filters of the ADA poll>
                 AND COALESCE(u.hold_enabled, true) = true AND <HOLD_OFFER_LIVE> ORDER BY sd.delivered_at
SQL_ACK_HOLD     /* hle:ack_hold */ UPDATE signal_deliveries sd SET acknowledged = true, acknowledged_at = NOW(),
                 executed = true, executed_at = NOW() FROM signals s WHERE sd.id = $1 AND s.id = sd.signal_id
                 AND <HOLD_OFFER_LIVE> AND NOT EXISTS (SELECT 1 FROM open_positions r WHERE r.user_id = sd.user_id
                 AND r.status = 'needs_recovery') RETURNING sd.id
SQL_PRE_ROW_HOLD /* hle:pre_row_hold */ INSERT INTO open_positions (user_id, signal_id, entry_order_id, symbol, hl_coin,
                 side, quantity, leverage, entry_fill_price, target_tp, target_sl, opened_at, status, entry_cloids, kind)
                 VALUES ($1, $2, 'pending-entry', $3, $4, $5, $6, $7, $8, NULL, $9, NOW() - INTERVAL '1 second',
                 'needs_recovery', true, 'hold') RETURNING id
SQL_HOLD_USED    /* hle:hold_used */ SELECT COALESCE(SUM(quantity), 0) FROM open_positions WHERE signal_id = $1
                 AND kind = 'hold' AND entry_order_id <> 'not-entered' AND opened_at > NOW() - INTERVAL '24 hours'
SQL_CLOSE_ROW    /* t1c:row */ today's columns + COALESCE(kind, 't1') AS kind
SQL_CLOSE_REARM  /* t1c:rearm */ UPDATE close_jobs cj SET status = 'pending', attempts = 0, created_at = NOW(),
                 updated_at = NOW(), last_error = 're-armed' FROM open_positions op, master_closes mc
                 WHERE op.id = cj.position_id AND mc.master_trade_id = cj.master_trade_id AND op.kind = 'hold'
                 AND op.status IN ('open', 'needs_recovery') AND cj.status IN ('failed', 'expired', 'done')
                 AND cj.updated_at < NOW() - INTERVAL '1 hour'
                 AND COALESCE(cj.last_error, '') NOT LIKE 'FAIL_S%_MISMATCH%' RETURNING cj.position_id
SQL_HOLD_CLOSE_LATE /* t1c:hold_late */ SELECT op.id, op.user_id, mc.master_trade_id, u.api_key, u.email
                 FROM open_positions op JOIN signals s ON s.id = op.signal_id
                 JOIN master_closes mc ON mc.master_trade_id = s.master_trade_id JOIN follower_users u ON u.id = op.user_id
                 WHERE op.kind = 'hold' AND op.status IN ('open', 'needs_recovery')
                 AND mc.received_at < NOW() - INTERVAL '1 hour'
-- MON ------------------------------------------------------------------------------------------------
SQL_EXIT_LABEL   today's text + op.close_job_fill_qty
SQL_PRE_ROW_TIME MIN(acknowledged_at) -> MAX(acknowledged_at)
SQL_SITOUT       /* mon:sitout */ INSERT INTO hold_sitouts (user_id, master_trade_id, reason)
                 SELECT $1::integer, s.master_trade_id, $3::varchar FROM signals s
                 WHERE s.id = $2::integer AND s.master_trade_id IS NOT NULL ON CONFLICT (user_id, master_trade_id) DO NOTHING
-- PG -------------------------------------------------------------------------------------------------
_ROW_COLS        + op.kind
SQL_PAST_MAX_HOLD + AND COALESCE(op.kind, 't1') <> 'hold'
SQL_CLOSE_BUSY   ($1 user, $2 coin or NULL) the three OR branches stay in their own brackets; inside the EXISTS add
                 AND ($2::varchar IS NULL OR EXISTS (SELECT 1 FROM open_positions o WHERE o.id = cj.position_id
                 AND COALESCE(o.hl_coin, split_part(o.symbol, '/', 1)) = $2))
SQL_HOLD_ROWS    /* hlg:hold_rows */ SELECT op.id, op.user_id, op.symbol, op.hl_coin, u.api_key, u.email
                 FROM open_positions op JOIN follower_users u ON u.id = op.user_id
                 WHERE op.status IN ('open', 'needs_recovery') AND op.kind = 'hold'
```
`SQL_ACK_DELIVERY`, `SQL_ENTRY_BLOCKER`, `SQL_PRE_ROW`, `SQL_PROMOTE`, `SQL_RECOVER` stay byte-identical (hash-pinned).

## 3. Order and parallel lanes

| Step | Builder | Tasks | Files owned |
|---|---|---|---|
| 1 | D | T0 | `follower_models.py`, new `hold_migrations.py`, `config.py`, `main.py`, `railway.json`, `tests/fakes/*`, new `tests/test_hold_migrations.py`, `tests/test_hold_migrations_pg.py` |
| 1 | Z | T5 | new `hl_hold_size.py`, `tests/test_hl_hold_size.py` |
| 2 | H | T1, T3, then T6, T7, T10 | HTL; new `tests/test_entry_sale_counted.py`, `test_hold_slots.py`, `test_hold_entry.py`, `test_hold_close_rearm.py`; `tests/test_entry_kill_recovery.py`, `test_entry_sql_pg.py`, `test_emergency_close_and_bracket.py`, `test_entry_one_shot.py`, `test_fail_closed_and_bounds.py`, `test_close_retry_sweep.py` |
| 2 | G | T2, T4, then T9, T8 | MON, PG; new `tests/test_hold_monitor.py`, `test_hold_guardian.py`; `tests/test_monitor_sql_pg.py`, `test_guardian_sql_pg.py`, `test_close_sweep_sql_pg.py`, `test_position_guardian.py`, `test_position_monitor.py`, `test_post_entry_recovery.py`, `test_master_close.py`, `test_own_share_exit.py`, `test_guardian_wave2.py`, `test_wave2_fixes.py` |
| 2 | E | T11 | FE; new `tests/test_hold_endpoint.py`; `tests/test_setup_and_broadcast.py` |
| 2 | U | T12 | `admin_dashboard.py`, `main.py` (T0 is merged by then); new `tests/test_hold_ui.py` |
| 3 | X | T13 | new `tests/test_hold_e2e.py`, `tests/test_hold_e2e_pg.py`, `docs/runbooks/HL_HOLD.md`; `tools/chaos_follower.py` |

- The four wave 2 leftovers are T1-T4 and open their lanes. T0 goes just before them because T2 needs its column.
- Within a step no two builders share a file. D and Z run together; H, G, E and U start once **both** are merged.
- If H needs a change in a test file that G owns, it reports it to the coordinator. After step 1 only the coordinator edits `tests/fakes/*`.
- T1/T3 and T2/T4 are separate commits, so they can ship without the hold. **T2 needs the `SQL_CLOSE_FILL` change of T1**: merge and
  deploy H and G together, or every CLOSE loses its TIME / LEADER label.
- The coordinator alone edits `tools/run_gates.py`, `CLAUDE.md` and `docs/` (X's runbook excepted).

## 4. Tasks

### T0. Migrations, models, switch, fakes (builder D)
- **Models:** as 2.1; `default` and `server_default` on `strategy`, `kind`, `hold_enabled`; new `HoldOffer`, `HoldSitout`
  (`autoincrement=False` on integer key columns); both in `__all__` and `required_tables`.
- **`hold_migrations.py`:** port Kraken main.py:305-376 and 435-457 (without the `DO $$` exit_type block) plus
  `ALTER TABLE open_positions ADD COLUMN IF NOT EXISTS close_job_fill_qty NUMERIC`.
  - `already_applied(cur, stmt) -> bool` (any doubt = False: the statement runs, all are idempotent)
  - `run(connect, sleep=time.sleep) -> (essential_failed, degraded)`: autocommit, `SET lock_timeout='5s'`, 3 tries per statement,
    7 connection tries, no connection = raise
  - `apply(connect, alert, sleep=time.sleep)`: an essential failure -> `raise SystemExit('HOLD_MIGRATION_ESSENTIAL_FAILED: ...')`
    (safe: no trading on a half schema; `SystemExit` also passes any `except Exception` around it). Any other failure -> `os.environ['HOLD_ENABLED'] = '0'` and `alert('HOLD_MIGRATION_INCOMPLETE', degraded)` (safe: hold off, ADA runs)
  - `ESSENTIAL` = the eight of Kraken main.py:462-467 plus `close_job_fill_qty` (the monitor reads it for every ADA exit).
  - `alert` writes `error_logs` and mails from a daemon thread, never on the import path.
- **`main.py`:** one call after line 434, inside `if DATABASE_URL`, outside the big try, before the routers. Leave 375-427 unchanged
  (`tests/test_unknown_outcomes.py` compiles part of it).
- **`railway.json`:** `"healthcheckPath": "/health"`, `"healthcheckTimeout": 600`.
- **`config.hold_switch()`** as 2.2.
- **Fakes** (additive): `add_position` default `kind='t1'`, `close_job_fill_qty=None`; `add_signal` `strategy='t1'`; `add_delivery`
  `delivered_at`, `offer_ms`, `failed`; the ADA poll fake honours a strategy filter when the SQL has one; a handler for every tag in
  2.5; `t1c:fill` adds to `close_job_fill_qty` only when the SQL text names that column, and `close_busy` filters by coin only when the SQL has
  `$2` (ATTACK 5: otherwise the fake hides a missing change). New `tests/fakes/fake_hold.py`:
  - `class HoldDB(CloseDB)` with `offers`, `sitouts`
  - `offer(db, user_id, mtid, offer_ms, ref, stop, r_b, n2) -> delivery` (a re-offer reuses the signal)
  - `add_bnb(venue, mark)`: szDecimals 3, maxLeverage 10, `marginTableId`, `marginTables` 10x then 5x from $3M, `dayNtlVlm` in the contexts
  - `fire_stop(venue, wallet, oid, px)`: removes the order, reduces the position, adds a fill with that oid, orderStatus `filled`
- **Failing tests first:** empty catalogue -> all run; migrated -> zero DDL; one missing -> only that one; each of the nine essential
  failures aborts; a lock timeout is retried; `DROP NOT NULL` fails -> hold off + alert, no abort; AST: the call sits outside the big
  try; raw `SQL_SIGNAL_V2_INSERT` on a `create_all` database reads back `strategy='t1'`; healthcheck present; `hold_switch` table (blank,
  junk, shadow, enforce). Postgres 17: old tables with rows -> read `t1`; a NULL `target_tp` inserts; second run is a no-op.

### T1. Leftover 1: an entry-path sale is counted (builder H). Must be done before other customers
- `_emergency_close_position` (HTL:1945): pass `outcome={'filled': 0.0, 'unproven': False}` to `hl_close_with_verification`. In a
  `finally`, before any mail or log write, call new `async _count_entry_sale(row_id, outcome)`; skip it when `position_id` is 0.
- ATTACK 4: `CancelledError` is not an `Exception`, so a rung cancelled in flight leaves `outcome` at zero while its order thread still
  sells. Run the ladder **and** the count as one shielded, retained task, as PG `_sell_ours` does. The test cancels while the order call is
  inside its thread, not during a sleep.
- Unproven -> `hold_sale(row_id)`. Filled > 0 -> `SQL_ENTRY_SOLD`; if that fails -> `hold_sale(row_id, total)` + critical
  `SALE_NOT_COUNTED`; the guardian's `_retry_sold` (PG:1219) writes it later. It never raises.
- Fails safe: until counted, nobody sells for the row (the customer's units survive; a leftover of ours keeps waiting, alarmed).
- `SQL_CLOSE_FILL` as in 2.5 (used only by the CLOSE job: HTL `record_close_fill` and HTL:2230).
- **Failing tests first:** SL fails, close fills, the customer buys the same size at once -> their units survive the lane; the same for a
  TP failure in shadow; unproven rung -> `sale_held`; failed write -> written later, once; cancelled during the ladder -> still counted.

### T2. Leftover 2: TIME / LEADER only from the CLOSE job's own fills (builder G)
- Add `is_hold(row)`: `str(row.get('kind') or 't1').lower() == 'hold'`.
- `_time_exit_label` (MON:748) uses `close_job_fill_qty` **instead of** `close_fill_qty`; NULL = 0; the DEFER rules do not change.
- `SQL_PRE_ROW_TIME` -> `MAX`.
- Fails safe: no job fill = no TIME/LEADER label; ADA falls back to the TP/SL distance as today.
- **Failing tests first:** hint set, `close_fill_qty` > 0 from a guardian sale, job fill NULL -> not TIME; with a job fill -> TIME /
  LEADER; an old acknowledged delivery plus the customer's own earlier sale -> not our exit.
- Existing tests to change: any that sets `close_fill_qty` to get a label also sets `close_job_fill_qty`
  (`test_master_close.py:607`, `test_own_share_exit.py:125`).

### T3. Leftover 3: `_close_counted` judges by our entry's real size (builder H)
- Delete the early return (HTL:2289-2290). After `share_view` and the `over` branch: if `counted >= view['quantity'] - lot/2` return
  `view` (skip `own_exit`).
- In the `except` branch: if `counted >= row quantity - lot/2`, do not use `_legs_rest_in_full`; back off and return None.
- Fails safe: with fills unreadable a fully sold row now **waits with its SL resting** instead of ending. Accepted cost: that SL could
  sell the customer's own units meanwhile; the opposite error leaves our own rest without a stop.
- **Failing tests first:** row 600, entry filled 1000, counted 600 -> 400 more sold, SL kept until then; the true full share -> done,
  customer's units untouched; unreadable -> pending, SL rests.

### T4. Leftover 4: a stop send that hangs is alarmed (builder G)
- `SEND_STUCK_S = 60.0`. In `_place_leg`, for `leg == 'SL'` (normal and blind), start `_watch_send(task, user, coin, row, cloid)` as its own
  task, kept in a set: `await asyncio.wait({task}, timeout=SEND_STUCK_S)`; not done -> critical `SL_SEND_STUCK`.
- It never cancels and never re-sends (a second stop is a decision for the next round). It must not live in the caller: the lane is
  cut at 150 s and the pass has no cut-off.
- **Failing tests first** (patch `SEND_STUCK_S`): stuck, also with the caller cancelled -> one alarm, one order; a quick send -> none.

### T5. Sizing (builder Z): `hl_hold_size.py`, pure, Decimal, never raises
```
coin_tiers(meta, coin) -> (tiers, max_lev, sz_decimals) | None
maintenance(tiers, notional) -> Decimal | None                 # masters venue_limits.py tier_params, with the deduction
@dataclass Leg(qty, mark, stop, side, tiers)                   # side 1 / -1
two_stop_ok(equity, legs) -> bool                              # unknown = False
size(equity, free, mark, stop, r_b, n2, meta, day_volume, used_qty, other_legs, scale=None) -> HoldSize(qty, leverage, reason, cuts)
```
- Tiers from the raw meta (`_hl_meta`), `marginTableId` -> `marginTables`. No id, or an id under 50, = one tier at `maxLeverage`; any
  other id not found = None.
- P = mark. `P <= stop * 1.01` refuses. `q = min(eq * r_b / (P - stop), eq * n2 / P) * scale` (default `hold_guard.size_scale()`).
- `mmr = 1 / (2 * tier maxLeverage)`; `lev = min(10, coin max, first tier max, floor(0.8 / ((P - stop)/P + mmr + 0.02)))`; under 1 refuses.
- Caps: `0.995 * first tier limit / P`; `0.05 * day_volume / P - used_qty`; `free * lev / P`. `free` already holds the 0.95 factor
  (HTL:963): do not apply it again. A missing or non-positive volume refuses.
- Two-stop: `equity - sum(qty * max(0, side * (mark - stop))) >= 1.25 * sum(maintenance(qty * max(mark, stop)))`; else shrink with
  `q = (eq - L_other - 1.25 * M_other) / ((P - stop) + 1.25 * mmr * P)`. Floor to the lot last, then recheck. Zero lots or under $10 = skip.
- Reasons: `HOLD_OK` or one of 2.4. Only `HOLD_INPUT_UNREADABLE` may be retried. Fails safe: anything unknown = no entry.
- **Failing tests first:** 5% stop -> 6x, 12% -> 4x; tier line; volume cap, `used_qty` exhausts it; None / NaN / bool in every input;
  table id not found refuses; property: locked margin >= stop loss + maintenance; thin account fails two-stop; ADA short as the other leg.

### T6. Slots (builder H)
```
@dataclass(frozen=True) Slot(row_id, coin, side, max_qty, order_ids, stop)     # max_qty = quantity - close_fill_qty + half a lot
async _other_slot(user_id, kind) -> Slot | None                                # raises on a failed read
_foreign_positions(state, slot) -> list                                        # live_positions (strict) minus the slot
```
- Exactly one row, and its coin is the other kind's coin (BNB for t1, ADA for hold); otherwise None, so **everything** blocks.
- `check_any_open_positions_or_orders(..., kind='t1')` still returns a 2-tuple. Read the slot before the venue; a failed read =
  `ReadFailed`. A position is ignored only on same coin, same side, size within `max_qty`; an order only if its coin matches and
  `str(oid)` is in `order_ids`. Unreadable = blocked.
- The body calls `_other_slot` again after dedup, for sizing and the shot; if that raises, release.
- `_entry_shot(..., t_pre, slot=None, min_price=None)`: `live_positions` -> `_foreign_positions`; `tp_price=None` drops the TP comparison;
  with `min_price` a price at or below it = `ENTRY_PRICE_PAST_LEVEL`. Still no await, limit check right before the submit.
- **Failing tests first:** ADA beside a hold enters, and the reverse; no order for: manual BNB on top, opposite side, a foreign BNB order,
  two hold rows, `needs_recovery` of either kind; manual BNB appearing between dedup and shot -> no IOC.

### T7. One entry pipeline (builder H)
- `@dataclass(frozen=True) EntryPlan(kind, symbol, has_tp, min_key_days, weight_reserve)`: T1 = ('t1', ADA/USDT, True, 8, 40),
  HOLD = ('hold', BNB/USDT, False, 30, 80). Passed to `execute_trade`, `_execute_trade_body`, `_refused_before_claim`; default T1. ADA's
  recorded order of calls does not change without a hold row.
- ATTACK 7: `_execute_signal_for_user` (HTL:2581) takes the plan, passes it to `_refused_before_claim` and `execute_trade`, and copies
  `strategy`, `offer_ms`, `hold_r_b`, `hold_n2`, `master_trade_id` into the signal dict it rebuilds. A missing `strategy` means `t1`.
- `execute_trade` refuses a signal whose `strategy` differs from the plan. The ADA poll adds `AND COALESCE(s.strategy, 't1') = 't1'`.
- **In flight, both kinds:** if `follower_guard.is_inflight(user)` return False before `mark`, with no await between check and mark; the
  delivery stays unclaimed and is retried. (Today HTL:1153 marks without checking.)
- A hold needs **both** allowlists. NULL key expiry stays allowed; under 30 days refuses.
- Order: checks -> claim (`SQL_ACK_HOLD`) -> dedup -> size -> leverage `ok`, cross -> pre-row -> shot (`min_price = stop * 1.01`) -> SL ->
  promote (NULL TP id). SL rejected -> emergency close (T1 counts it); SL unknown or a failed promotion -> as ADA today: the row stays
  `needs_recovery` for the lane, the stop is kept.
- Sizing: one `meta_and_asset_ctxs` read (weight 20) gives `markPx` and `dayNtlVlm`. `used_qty` = `SQL_HOLD_USED`, read while
  `_entry_lock` is held (the pre-row commits before the release; assumes one replica, as `hl_rate` does). A failed read or
  `HOLD_INPUT_UNREADABLE` = release; every other reason = error row + warning mail, delivery used up. Log `cuts`.
- `_Equity` also keeps `.state`: the other leg's live size comes from it.
- **ADA with a slot only:** after sizing, before leverage, `two_stop_ok` on both legs. False, or no stop on the hold row =
  `ENTRY_MARGIN_STRESS` (row + alarm, terminal). A failed read = release. ATTACK 6: `coin_tiers` None or a mark missing for either leg = reload the meta once,
  then release with `HOLD_INPUT_UNREADABLE`; only a computed failure is terminal.
- `_write_pre_row(..., kind='t1')` picks the INSERT; the master-closed check, blocker and ack-touch stay shared.
- `poll_and_execute`: close jobs, ADA, then the hold leg in its own try, also when no ADA signal is pending. `self._claimed_users` is
  cleared each cycle, filled on every successful claim, and skipped by the hold leg.
- Holds run only while `config.hold_switch()['effective']` and BNB is in `asset_meta`; check again right before the claim. Requested but not
  effective -> `HOLD_NOT_EFFECTIVE` hourly.
- **Failing tests first:** a re-offer on a 5-day-old signal enters at the new mark with the original stop; `err` from `update_leverage` -> no
  entry; sit-out, closed trade, failed delivery, same leader under another id (also an **ended** row) -> no claim; two users share the
  volume cap; a raising hold poll leaves ADA and closes running; ADA claimed -> hold next cycle; ADA unclaimable -> hold still enters;
  mode leaves enforce between poll and claim -> no entry; user on one allowlist only -> no order; user in flight -> delivery unclaimed.
  Kill matrix for a hold, alone and beside ADA: stop + open row, or flat + ended row. All new SQL on Postgres 17, hashes added.

### T8. Guardian by kind (builder G, after T9)
- `_rec(row) -> Optional[bg.Rec]`: not a hold -> `rec_from_row(row, 'mark', bg.TP_TRIGGER_LIMIT)`; a hold -> `bg.Rec` with `tp=None` and the
  same oid, trust and `created_ts` fields; None if the side is 0 or the SL is not finite and > 0. Replace all five calls (PG:1043, 1389,
  1391, 1395, 2217).
- `_leg_keys(row)`: `('sl_order_id',)` for a hold, else both; used in `_fill_possible` and `_legs_rest_full`. `_adopt_row_legs` and
  `_replace_recorded_legs` skip the TP tuple; no TP_MISSING, no TP_LEVEL_UNKNOWN for a hold.
- `_invariant`, hold: if `churn.filter` returned `SL_UNMAINTAINABLE`, use the plan from before the filter and keep its alarm.
- `_execute`, hold:
  - CLOSE `SL_MISSING_PRICE_BEYOND`: `_refresh_marks(lane=True)` first. Sell only if that read worked **and** the mark is at or past
    `target_sl`; otherwise turn it into PLACE_SL at `target_sl` for `pos.qty`. Fails safe: an unreadable price places a stop, never sells.
  - PLACE_SL returned False on an `open` hold: critical `HOLD_SL_REPLACE_FAILED`, stop the plan, retry next pass, **no sale**. On a
    `needs_recovery` hold the close stays as today.
- Lane, `needs_recovery` hold: a covering stop (recorded, or named by cloid) -> `open` in every mode, no order. Naked: enforce
  re-places, shadow/off closes. Fills unreadable: one blind stop at most, never a close.
- Busy per coin: `_busy(user_id, since=None, coin=None, jobs=True)`, `_close_busy(user_id, coin=None)`. User-level calls (PG:1310, 1326,
  1336, 2135, 2161) pass `jobs=False`; every other call passes its coin, `_sell_held` (PG:1186) included. `_lane_pair` and `_pass_pair`
  start with `if await self._close_busy(uid, coin): return await self._yield(user, coin)` (`_pass_pair`: after the `needs_recovery`
  return). `_note_just_entered` drops its `_close_busy` test. A failed busy read stays "not busy", as today.
- **ATTACK 2, unrecorded stop.** A timed-out stop send that landed, and the blind stop (`record=False`, PG:1102), rest without their id on
  the row; the pass never writes it, so T6 would treat our own stop as foreign and refuse every ADA entry for weeks. In `_pass_pair`,
  for an `open` hold in enforce with proven fills: set `row['_ours']` from `_own_legs` as `_lane_pair` does, then `_adopt_row_legs` and
  `_replace_recorded_legs` (SL only) before `_invariant`. Only a cloid naming this row counts. Tests: unknown send that rests, and a
  blind stop followed by readable fills -> the id is saved and the ADA slot check accepts it; a customer's stop at our level is not adopted.
- **ATTACK 3, never entered.** `_end_flat_row` (PG:972) writes only `closed_manual`, so a hold whose process died before the IOC would
  be blocked from every re-offer. For a hold with `entry_cloids`: every entry cloid ABSENT, or terminal with zero fills ->
  `SQL_ROW_NOT_ENTERED`. Any doubt keeps `closed_manual` / `pending-entry`, which blocks (fails safe: a missed hold, never a second
  entry). ADA unchanged. Tests: kill before the IOC -> re-offer enters once; one unreadable cloid -> still blocked.
- `_report_hold_mode(mode)`: first in `_lane_tick`, own try; only when mode is not enforce: `HOLD_ROW_NOT_ENFORCED` per `SQL_HOLD_ROWS` row
  (hourly through `_alarm`).
- **Failing tests first:** correction 2 in all three modes: restored, no order, id saved; stop deleted -> one stop, no TP, no TP alarm;
  short, moved, duplicate stop -> one correct stop; deleted 5 times in 30 min -> placed each time, no sale; three rejections on an open
  hold -> alarm, no sale; cached mark below but fresh above -> stop; fresh below -> reduce-only close; fresh unreadable -> no close;
  unreadable fills with the SL in full -> no fills read, no order; without -> one blind stop; ADA and BNB rows, one broken -> only that
  coin, both ways; BNB job with `pending_cloid` -> a missing ADA SL is repaired; 25 users with two rows fit one tick; hold at 171 h -> no
  alarm; shadow -> one alarm an hour. Changed SQL on Postgres 17.
- Existing tests to change: `_busy` stubs (`test_position_guardian.py:600`, `test_post_entry_recovery.py:361`); `test_close_sweep_sql_pg.py:82`
  (second argument None).

### T9. Monitor by kind (builder G, before T8)
- `get_open_positions` + `op.kind`. `hold_exit_type`: hint `LEADER` -> LEADER; else SL if `exit_price <= target_sl * (1 + tol)`;
  else None. Anything non-finite, unparsable or non-positive -> None. A TIME hint gets no special label. Never reads `target_tp`.
- `check_position` and `_check_own_share`: for a hold compute the label from `evidence.avg_price` before `_clear_legs`. None ->
  `_needs_review(...)`, with `flat=False` in `_check_own_share`.
- `async _hold_sitout(position, reason)`: never raises; a failure = `HOLD_SITOUT_FAILED`. In `_record`: before `record_close` when the label is
  SL. In `_needs_review`: after `_clear_legs`, before `_end_row`. Fails safe: a crash between leaves a sit-out and an open row, which is
  processed again; the ended row itself also blocks a re-entry.
- MON:1068: a hold without `signal_id` -> `_needs_review`, never `find_matching_signal`.
- **Failing tests first:** exit at the stop -> SL, one trade, sit-out; LEADER with job fills -> LEADER, stop cancelled; exit 5% above the
  stop -> `needs_review`, no trade, totals unchanged, sit-out, stop cancelled; the same with the customer's own BNB left; ADA recorded with
  BNB open and the reverse; a later customer BNB buy and sell does not change our exit; failed sit-out write -> trade still recorded.
  Postgres 17: the sit-out insert twice, the label SELECT.

### T10. CLOSE jobs of a hold (builder H)
- `_close_counted`: for a hold the leg proof is `('sl_order_id',)` in both reads.
- `_close_settle`, FAIL_SIDE_MISMATCH: store `FAIL_SIDE_MISMATCH: <detail>`.
- Second lock: `convert_symbol_to_hl(payload_symbol)` differs from the row's coin -> job `failed`, `FAIL_SYMBOL_MISMATCH: ...`, critical, no
  order. Compare **coins**, not strings: a legacy symbol format must not block an ADA CLOSE.
- `SQL_CLOSE_REARM` after the sweep, own try, only with `CLOSE_JOBS_ENABLED` on. `pending_cloid` is left alone: the retry settles it first
  (HTL:2017-2026), so a re-arm cannot oversell.
- `HOLD_CLOSE_NOT_DONE` from `SQL_HOLD_CLOSE_LATE`: once per 24 h per row (in memory).
- **Failing tests first:** failed -> closed an hour later; expired with `pending_cloid` never oversells; mismatch and ADA jobs never
  re-armed; BNB CLOSE leaves ADA's position and orders identical, and the reverse; unreadable fills, SL resting in full -> hold closes;
  the same with the SL short -> nothing sent.

- **ATTACK 1, false flat.** One `user_state` reply without BNB ends the job `done` today (HTL:2385-2389, 2248-2250) and the sweep never
  reopens it: the leader's close would be lost on a trade without TP or time limit. For a hold, "flat" needs a second good read at
  least 2 s later before the job ends `done` or the SL is cancelled; the second read not flat or unreadable = retry. An active hold row
  whose job has been `done` for over 1 h is re-armed (2.5); safe, because the share is recomputed from our own fills each time and an
  unproven share sells nothing. Tests: one false flat then live, before any order and after the ladder -> closed, SL kept until then; a
  re-armed `done` job on a really flat coin sends nothing; the same with the customer's own BNB on the coin -> none sold.
- HTL reads `row['kind']` itself (`str(row.get('kind') or 't1').lower() == 'hold'`): `is_hold` is builder G's and not merged yet.

### T11. Endpoint (builder E)
- `_hold_eligible_users(db, signal_db_id, mtid, leader_trade_id)`: access, agent, credentials, `hold_enabled` not false, on
  `HOLD_USER_ALLOWLIST`. Excluded: any row of this trade or of the same leader trade **in any status** except "never entered" (2.1); a
  sit-out; an unacknowledged, unfailed delivery of this signal under 15 min old. A read error = 500, nothing written.
- `POST /api/broadcast-hold`, port of Kraken FE:668-746, in this order: master key; `hold_guard.validate_hold_payload` -> 422;
  `config.hold_switch()['effective']` false -> 200 `skipped: HOLD_DISABLED`, nothing written; same (id, offer_ms) -> 200 duplicate; id in
  `master_closes` -> 200 `HOLD_ALREADY_CLOSED`; known id with a non-hold signal or changed ref / stop / r_b / n2 -> 422; new id for a known
  leader trade -> 409 + `HOLD_DUPLICATE_LEADER_TRADE`; then signal, deliveries (`offer_ms` set) and `HoldOffer` in **one commit**.
- `IntegrityError`: roll back, re-read `hold_offers`; duplicate only if this (id, offer_ms) is stored, else 500 (the relay retries).
- `func.coalesce(Signal.strategy, 't1') == 't1'` in latest-signal (FE:582), failed-signals (FE:855), retry-failed-signal (FE:906, join
  `Signal`; a hold answers 404). A CLOSE does not acknowledge deliveries (spec section 12).
- **Failing tests first:** Kraken's `test_hold_entry.py` endpoint cases; a `pending-entry` row ended as `closed_manual` blocks, a
  `not-entered` one does not; polling latest-signal leaves a 5-day-old hold's delivery unacknowledged; retry on a hold -> 404, unchanged;
  a failure before the commit leaves nothing and the same offer then works; `IntegrityError` without a stored offer -> 500.

### T12. Screens (builder U)
- `admin_dashboard.py`: select `op.kind`; NULL TP or entry -> None, shown as "-", risk / reward 0; try per row, a bad row is logged and the
  others still show; hold reason: "BNB hold ended without a known exit: check the account".
- `GET /api/portfolio/open-positions`: drop the three unknown columns; keep the keys (`filled_quantity` = quantity, `avg_entry_price` =
  entry_fill_price, `fill_count` = 1). Add `kind` per row and top-level `hold_open` =
  `EXISTS (... user_id = $1 AND kind = 'hold' AND status IN ('open', 'needs_recovery'))`.
- Dashboard: static `<div id="hold-warning" style="display:none">` above `open-positions-list` (main.py:3256), shown only while `hold_open` is
  true, in the filled and the empty branch; on a fetch error leave it as it is. Double every brace. Text:
  > **Your BNB hold is open.** Its size does not change when you move money. If you withdraw now, the full position stays open, so if the
  > stop is hit it costs a larger share of what is left in your account. Money you deposit now is used from the next BNB hold on.
- `delete-review-position` (main.py:777): same transaction, before the DELETE: insert a sit-out (`REVIEW_DELETED`) for a `needs_review`
  hold row with a `master_trade_id`, `ON CONFLICT DO NOTHING`. If the insert fails, nothing is deleted (safe: the row keeps blocking).
- **Failing tests first:** a hold row plus an ADA row -> both listed and rendered; NULL entry -> listed; endpoint SQL names only model
  columns; `hold_open` for `open`, `needs_recovery`, ADA only; rendered f-string holds the warning once, hidden; deleting a hold writes the
  sit-out, deleting ADA does not.

### T13. End to end (builder X, last)
Real loop, guardian (enforce) and monitor on one `HoldDB` and venue. After every step: no open row without a covering stop, no foreign
order touched, at most one trade per row.
1. Offer -> hold with stop, no TP -> ADA enters beside it -> ADA TP fires -> `leader_exit` -> LEADER, one trade, book empty.
2. Offer missed; re-offer on a 5-day-old signal -> enters. 3. Stop fires -> SL, sit-out -> re-offer refused -> a new leader trade enters.
4. CLOSE commits between claim and pre-row -> no order. 5. Kill after the SL, before promote -> restored, zero sells, all modes.
6. SL rejected 3 times on an open hold, then accepted -> never sold. 7. Fills unreadable at `leader_exit`, SL in full -> closed.
8. Customer holds 2 BNB of their own -> 2 remain. 9. CLOSE fails, one hour -> re-armed, closed; side mismatch -> never.
10. Old acknowledged delivery plus an earlier customer sale -> not our exit. 11. BNB CLOSE unresolved, ADA stop deleted -> re-placed.
12. `HOLD_ENABLED=0` or mode not enforce with a hold open -> no entry; CLOSE and stop stay.

Postgres 17: the real endpoints with the asyncpg loop, scenarios 1-3, and the migration run twice.
Chaos (owner-run testnet): `legs_state` NULL-safe (line 83); case `f` BNB stop cancelled -> re-placed; case `g` ADA and BNB open, CLOSE
BNB -> ADA bracket untouched; `--cases` accepts a-g (line 256).
Runbook: the spec 3.8 list, plus `SELECT` checks for active holds and for jobs with `pending_cloid`.

## 5. Checks
- Per builder: new tests seen failing first; then once every test file that imports what they changed.
- Coordinator, after step 1 and after step 3: the full gate once. Add to `run_gates.py`: `hold_migrations.py`, `hl_hold_size.py`, `config.py` in
  `MODULES`; all new non-`_pg` test files in `TESTS`; `HOLD_ENABLED`, `HOLD_USER_ALLOWLIST`, `HOLD_SIZE_SCALE`, `HOLD_MAX_RISK_PCT`,
  `HOLD_SL_MATCH_PCT` and `ENTRY_USER_ALLOWLIST` (missing today) in `SCRUB_ENV`.
- All `_pg` files on Postgres 17 once, after step 3. The kill matrix for a hold, alone and beside ADA. Shared files sha-equal.
- Two Opus reviews: money safety; parity with Kraken. Ask both: what can a customer influence through the delivery endpoints?
- Deploy conditions: zero active rows and zero open close jobs (an old job fill has no `close_job_fill_qty`); `HOLD_ENABLED` unset. After
  the deploy: the healthcheck passes and one container is left running.

## 6. Open questions for the owner
None. Everything here follows an existing ruling, Kraken's behaviour, or the safe direction.

## 7. Known limits to add to the notes
- `fetch_fills` raises after 5 pages of 2,000 (MON:177-197). A very active customer in a weeks-long hold can become unreadable: the row stays
  open, unbilled, alarmed hourly, and blocks a new BNB entry. Its CLOSE still works through the SL proof.
- A hold sold more than 2% above its stop (emergency close, sale by hand) ends in `needs_review`, unbilled, with a sit-out. As Kraken.
- An ADA entry that arrives while the guardian swaps the hold's stop can see an unrecorded order and be lost. As Kraken.
- `CLOSE_SKIP_INACTIVE_USERS=1` jobs (`skipped`) are never re-armed. `HOLD_CLOSE_NOT_DONE` still alarms.
- A permanently failing hold CLOSE mails about hourly.

## 8. Not verified
- HL's live meta for BNB: margin table, the "id under 50" rule, `szDecimals`, tick; ADA's maximum leverage. Testnet run 2.
- That HL rejects a sell stop triggered above the mark; whether the $10 minimum applies to reduce-only stops; how far back fills go.
- The live schema: the three extra `open_positions` columns, extra `trades` columns.
- Railway: that a failed healthcheck keeps the old container, and how long two containers overlap. The entry lock, in-flight token, volume
  cap and weight meter are per process; across containers only the database locks and conditions protect.
- Two-row capacity of a guardian tick: T8's test must prove it. Nothing was run while planning.

## 9. Outside the spec (not to be built here)
Unique index on `hold_leader_trade_id`; naming an open hold in key-expiry mails; listing withdrawals made during a hold; labelling SL by the
stop's order id instead of price; keeping each row's entry fill to shorten the fills window; `/api/acknowledge-signal` lets a customer move
their own `acknowledged_at`; `trade_reconciliation.py` inserts name columns the model lacks; the admin reset omits `open_positions`.
