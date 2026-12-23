# CLAUDE.md — hyperliquid-nike-rocket-api

> Keep this file lean (it loads into every session). Detailed change history lives in
> `docs/progress/` — read those on demand, don't paste them here.

<!-- FULL-WORKFLOW:START -->
## Full workflow (Opus 5.6, multi-agent)
Before each wave, reread root `CLAUDE.md`. The coordinator runs Claude Opus 5.6 (`claude-opus-5-6`). To save credits (owner 2026-10-08), builders, integrators/mergers and recon that weighs sources run Sonnet 5.6 (`claude-sonnet-5-6`; `builder` agent or `model: 'sonnet'`); pure lookups (file search, reading logs/test output, summaries) run Haiku 5.5 (`Explore` / `log-reader` agents or `model: 'haiku'`); planners and plan judges, adversarial reviewers (always the money-safety lens) and QC stay on Opus 5.6 (`model: 'opus'`, or the read-only `reviewer` agent for reviews; a generic dispatch never omits `model`, the default is Sonnet). Escalate a shortfall in order: a self-check (test/build/gate), then effort one step (never above `medium`), then a bigger model (`~/.claude/CLAUDE.md`).
Routine work: the coordinator builds, then one fresh, independent, read-only reviewer checks it.
"Full workflow" (high-risk or explicitly requested) runs five stages in order, scaled to the task:
1. **Plan** — several independent planners converge on an exact consensus spec BEFORE any code.
2. **Build** — builders implement strictly to the spec (disjoint files, or worktrees where they would overlap).
3. **Review** — fresh adversarial reviewers on independent lenses (correctness, coverage, regression, security/money-safety, voice).
4. **QC** — the coordinator re-verifies every finding, fixes each worth fixing (nits too when cheap and correct), reruns affected gates, and sends material fixes to fresh review.
5. **Deliver** — CLAUDE.md for durable facts only + a dated `docs/progress/` entry; commit, fetch, rebase on current `origin/main`, rerun gates, push only the feature branch (`--force-with-lease` only after rewriting a published branch).
Keep this block identical in the root `CLAUDE.md` of all four rocket repos (massive-rocket-algos, kraken-nike-rocket-api, hyperliquid-nike-rocket-api, hyperliquid-vault-rocket-api) and log each touched repo in its `docs/progress/`.
<!-- FULL-WORKFLOW:END -->

## What this is
The **follower / customer service** for $NIKEPIG's Massive Rocket. The master
(`massive-rocket-algos`, a separate repo) trades its own account and broadcasts
signals; this service mirrors those signals onto **paying customers' own Hyperliquid
accounts**. FastAPI, deployed on **Railway** (`railway.json`). **Postgres-backed**
(SQLAlchemy). **Live money, customer-facing** — verify before deploy.

- Customers sign up, then enter their **Hyperliquid API-wallet** credentials at `/setup`.
  Creds are stored **encrypted** (Fernet, `CREDENTIALS_ENCRYPTION_KEY`) in
  `follower_users` — see `User.set_hl_credentials` / `get_hl_credentials`
  (`follower_models.py`). API wallets **cannot withdraw**, only trade.
- Billing is 30-day rolling (`billing_service_30day.py`, `config.py` fee tiers).

## Layout (key files)
- `main.py` — the FastAPI app: routes, admin endpoints, and the customer **dashboard
  HTML** (`/dashboard`, ~L1804) plus `/setup` (`/setup` served from `setup.html`).
  **Huge file.** The dashboard is one big Python **f-string**.
- `follower_endpoints.py` — customer API: `POST /api/setup-agent` (validates + encrypts
  + stores creds, sets `api_wallet_expires_at = now + 180d`, ~L1048), `GET
  /api/agent-status` (~L1079), `/api/start-agent`, `/api/stop-agent`.
- `follower_models.py` — SQLAlchemy models. `User` (`follower_users`) holds
  `hl_private_key_encrypted`, `hl_wallet_address`, `api_wallet_expires_at` (L89), billing.
- `api_expiry_service.py` — **authoritative** API-wallet expiry service: 6-hourly cron
  that emails reminders (30/14/7/3/1 days, Resend) and **deactivates** the agent on
  expiry (`days_left < 0` → `agent_active=false`). Also the admin `/admin/api-expiry/*`.
- `hosted_trading_loop.py` — executes signals per customer. One row per trade: a `needs_recovery` **pre-row**
  (`entry_cloids=true`) is committed BEFORE the IOC, promoted to `open` by one UPDATE; every failure updates that same
  row or leaves it to the recovery lane (never DELETE it: `close_jobs` references it). Markers in `entry_order_id`:
  `pending-entry` = may have traded, `not-entered` = nothing entered. The entry is ONE thread job (`_entry_shot`: flat
  re-read, live mid, past SL/TP, 120 s start limit, submit), then SL first, then TP, both sized to the confirmed fill.
  An unknown outcome is never re-sent: `_settle_entry` asks orderStatus by cloid. No DB statement between the IOC and
  TP placement; one user at a time from ack to IOC (`_entry_lock`). A read that fails before any order releases the
  delivery (retried inside its 15 min); once an order may have been sent it is never released.
  Key and wallet are read again under the in-flight token (changed = released), and setup refuses a new wallet while
  that token is held.
  Entry rules: ADA only on the `t1` path; `ENTRY_USER_ALLOWLIST` (blank = NOBODY, `*` = all; never affects closes, guardian, monitor);
  key valid 8 more days; account mode in `HL_ACCOUNT_MODES_ACCEPTED`; leverage is raised to fit the free margin, the
  size never shrunk; no claim above HL weight 1000/min. Entry SQL is hash-pinned in the gate: a change means running
  the `tests/*_sql_pg.py` files on a real Postgres 17.
- **BNB hold (wave 3, built, OFF):** `kind='hold'` rows beside the ADA (`t1`) row: long BNB, a stop, no TP (`target_tp` NULL), ends on
  the stop or the leader's CLOSE. Runs only with `HOLD_ENABLED=1` AND `GUARDIAN_MODE=enforce` AND the user on both
  `HOLD_USER_ALLOWLIST` and `ENTRY_USER_ALLOWLIST` (blank = nobody). Offers: `POST /api/broadcast-hold`, one per (trade, `offer_ms`),
  re-offered daily; sizing `hl_hold_size.py`; schema `hold_migrations.py` (an essential failure aborts the boot, any other forces the
  hold off). Same pipeline as ADA (`EntryPlan`); up to 4 customers at a time in background tasks (`_hold_running`) that no cycle
  waits for; ADA goes first. The other kind's one open row and its recorded orders do not block an entry (`Slot`); both stops hit
  must leave 1.25 x maintenance margin. The guardian never sells an open hold for churn or a rejected stop, and by price only on a
  mark read right then. An exit that is neither the stop nor the leader = `needs_review`, unbilled. One user's CLOSE jobs run in
  order. Owner runbook: `docs/runbooks/HL_HOLD.md`; no rollback and no leaving enforce while a hold row is active.
- `hl_orders.py` — client order ids (cloid names row + leg + sequence), `submit` / `resolve`; UNKNOWN is the default
  answer. Every signing call holds `exchange_lock`. `hl_account.py` — account mode and key-role reads.
- **Unified accounts (built, OFF until `HL_ACCOUNT_MODES_ACCEPTED` names `unifiedAccount`; spec
  `docs/superpowers/specs/2026-12-23-hl-unified-accounts-consensus.md`):** the money is read from the spot state
  (`hl_account.unified_balance`), the perp money fields never; USDC also backing another dex or order refuses the entry
  (`ENTRY_SHARED_MARGIN`); BNB hold needs `HL_UNIFIED_HOLD=1`; an env mode the code cannot read accepts nobody. Never
  remove `unifiedAccount` from the env while such customers exist (the hourly check would book a false withdrawal).
- **Our share (guardian, monitor and CLOSE job use the same `position_monitor.share_view`):** our size is what OUR entry
  order filled minus what OUR exit orders sold, cut where the position went through zero after our entry. The live size
  only caps it. An order is ours only by recorded id or cloid. Profit = own exit average - own entry average, never HL's
  blended `closedPnl`. "Could not read" never becomes an answer.
- `position_guardian.py` (Wave 1, started in `main.py` after the expiry checker) — two asyncio tasks:
  the **recovery lane** (every 30 s, in **every** `GUARDIAN_MODE`, charge-only I/O) owns `needs_recovery` rows;
  the **pass** (a tick every 120 s: users with an open row; everyone every second tick; a signal defers it once, to the
  end of its 180 s window) runs the two-leg invariant. About 25 open-row users fit one tick.
  A guardian sale holds the user's in-flight token and is written to `close_fill_qty` before the token goes; an unproven
  one holds the row (`hold_sale`).
  `GUARDIAN_MODE=off|shadow|enforce`, **default shadow** (shadow = log-only `GUARDIAN_WOULD_*`). Rowless
  positions only alarm. A `pending-entry` row is judged by its entry cloids (rows without `entry_cloids`: by the fills,
  one opening order within 180 s of `opened_at`; else `ROW_ENTRY_UNPROVEN`). Unsaved legs are adopted only by cloid
  (`ROW_LEG_ADOPTED`). A row whose entry filled is never ended here: it goes `open` and the monitor records it once.
  Fills unreadable = at most one resting reduce-only stop (a rejected one is replaced, 5 tries), no close, no TP.
  A row never goes `open` while the raw plan says the SL does not cover (`RECOVERY_SL_UNCOVERED`); shadow/off
  cancel duplicate legs before restoring. A recorded leg id that is gone from the book or does not fit the
  position is first replaced by the duplicate that does (`ROW_LEG_REPLACED`, every mode).
  Its Info/Exchange carry a 10 s timeout; a timed-out SL placement is unknown, never
  a reason to close.
- `hl_rate.py` — process-wide HL weight meter (one 60 s window; assumes 1 Railway replica). Full-pass reads
  wait under `HL_WEIGHT_CEILING` (700) and `HL_GUARDIAN_WEIGHT_PER_MIN` (300); trading, monitor, mutations
  and the lane only charge. HL's own limit is 1200/min per IP.
- Shared Wave 1 modules: `bracket_guard.py` (byte-identical to `massive-rocket-algos`), `follower_guard.py`,
  `hold_guard.py` and `signal_guard.py` (byte-identical to `kraken-nike-rocket-api`). Never edit one copy alone.
- **T1 CLOSE (protocol 2, branch `claude/t1-close`; spec massive-rocket-algos
  `docs/superpowers/specs/2026-10-06-t1-live-design.md` s19):** the master's 168 h time exit reaches followers as
  `POST /api/broadcast-close` (master key; `close_guard.validate_close_payload` -> 422 before any write). Receipt is
  idempotent (`master_closes` PK = `master_trade_id`) and creates one `close_jobs` row per matched position; matching
  is ONLY `open_positions.signal_id -> signals.master_trade_id` (v2 entries carry the id; NULL/legacy rows are never
  touched). `HostedTradingLoop.process_close_jobs()` runs them every loop cycle BEFORE the signal poll, under the
  user's in-flight token: TP cancel by id -> `exit_hint='TIME'` -> reduce-only close of min(venue, row remainder)
  -> verify flat -> `close_fill_qty` += fill -> SL cancel by id (also when only our share is sold). `position_monitor` labels the exit `TIME` only with
  `exit_hint='TIME'` and `close_fill_qty > 0`. `close_guard.py` + `tests/test_close_common.py` are byte-identical with
  Kraken; `tests/fixtures/close_v2.json` with Kraken and the master. Events: `logs/close_events.jsonl` + logger
  `close_events`.
- `config.py` — fee tiers + `utc_now()` / `ensure_utc_aware()` tz helpers.
- HTML: `setup.html`, `signup.html`, `login.html`; the dashboard is inline in `main.py`.

## ⚠️ Gotchas — verified, high-impact
1. **The `/dashboard` HTML is a Python f-string** (`html = f"""…"""`). Every literal
   CSS/JS brace must be **doubled** (`{{` / `}}`); it has no interpolation left (the key is read in the browser by
   `static/key_intake.js`, never by the route: keep it that way, and send the key as `X-API-Key`, not in an address).
   An undoubled brace either fails `py_compile` (if it forms an invalid expression) or —
   worse — silently interpolates a Python name at render and 500s `/dashboard` for
   **every** customer. Always render-test after editing it (see Gates).
2. **Two status renderers both write `#agent-status-display`.** `displayAgentStatus`
   (lean, banner-only) runs on a **30s interval**; `checkAgentStatus` (full — also badge +
   Start/Stop buttons + details) runs on load / refresh / after start-stop. Keep their
   per-state banner copy **byte-identical** or the banner flips every 30s, and remember
   the interval renderer does **not** manage badge/buttons except where explicitly mirrored.
3. **`api_wallet_expires_at` may be NAIVE UTC** (setup writes `datetime.utcnow()`).
   Always stamp `tzinfo=utc` before comparing. **Legacy NULL = unknown, never "expired."**
   The UI `expired` flag is `days_remaining < 0`, deliberately identical to the boundary
   `api_expiry_service.py` deactivates on, so UI and backend never disagree.
4. **Customer creds are encrypted at rest** and API wallets expire (max 180d). Renewal is
   customer self-serve via `/setup` (the browser fills in the key) — the service never sees raw keys long-term.
5. **Roll back the guardian with `GUARDIAN_MODE=off|shadow`, not a code redeploy.** Only the Wave 1
   recovery lane (`position_guardian.py`, runs in every mode) acts on `open_positions` rows with
   `status='needs_recovery'` (ENTRY_UNCONFIRMED, SL_/TP_FAILED_CLOSE_FAILED: possibly naked positions);
   pre-Wave-1 builds ignore them. If a code rollback is unavoidable, first run
   `SELECT id, user_id, hl_coin, side, quantity, entry_order_id, sl_order_id, tp_order_id, opened_at FROM
   open_positions WHERE status='needs_recovery'`, then wait for those rows to clear or resolve each by hand (close
   it or attach an SL) and check each account's open orders. A `needs_recovery` row
   refuses the claim: that user gets no new entries until it is resolved.
6. **error_logs names:** guardian rows are stored `GUARDIAN_<CODE>` (e.g. `GUARDIAN_ROW_AMBIGUOUS`),
   entry-path rows bare (`NEEDS_RECOVERY_RECORDED`, `POSITION_RECORD_FAILED`, `EMERGENCY_CLOSE_FAILED`,
   `HL_UNEXPECTED_STATUS`, `ENTRY_*`, `MONITOR_*`, `CLOSE_*`, ...). Query with the stored name.
7. **`ADMIN_PASSWORD` has no default** (SEC-3): every admin route answers 503 until it is set on Railway.
8. **`MASTER_API_KEY` has no default** (SEC-2): `/api/broadcast-signal` answers 503 while it is unset. The
   payload is checked by `signal_guard` (422 before any DB write; `risk_pct` required, `0 < risk_pct <= 0.03`).
9. **HL SDK shapes:** `open_orders()` has no `reduceOnly` and returns int oids; read legs with
   `frontend_open_orders` and compare oids as str. An envelope `status='ok'` does not mean filled: check
   `statuses[0]`, and prove a close with a flat re-read.
10. **T1 CLOSE switches:** `CLOSE_JOBS_ENABLED=0` = kill switch (the endpoint still records closes + jobs; set
   back to 1 to run the backlog; jobs older than 24 h expire with `CLOSE_JOB_EXPIRED`). Default closes stopped/unpaid/
   no-access users too (a CLOSE only removes risk); `CLOSE_SKIP_INACTIVE_USERS=1` skips them (job `skipped` + alarm).
   `CLOSE_KNOWN_SYMBOLS` only ADDS symbols (ADA and BNB always count). A job with an order out (`pending_cloid`), a
   just started one, or one `done` < 180 s ago makes the guardian treat the user as busy; a waiting one does not (the
   guardian may place the SL, not close or place a TP). Before rolling back below `claude/t1-close`, resolve every
   `SELECT * FROM close_jobs WHERE status IN ('pending','deferred') OR pending_cloid IS NOT NULL` by hand; the new columns/tables are additive.

## Gates (this repo)
- `pip install -r requirements-gate.txt` (CPython 3.13; not the production set), then `python tools/run_gates.py`
  must print `GATES PASS` (0 failures, errors, skips; shared-file sha256 equal). Tests run offline with the
  network blocked; fakes live in `tests/fakes/`. `tools/chaos_follower.py` is owner-run only, on HL testnet.
- Dashboard edits: `python -m py_compile`; render the dashboard f-string in isolation (extract via `ast`, `eval`
  with only `api_key` in scope — proves no stray interpolation without the full app installed);
  unit-check server logic on edge inputs (NULL / naive / aware / past / today / malformed).
- Review findings are verified by a skeptic that tries to refute them; only CONFIRMED ones survive.

## Conventions
- Develop on the session's feature branch; commit + push there; **no PRs unless asked**.
- `python -m py_compile` after edits. **Live money** — verify before deploy.
- Timezone-aware datetimes everywhere expiry/billing is compared (naive stored = UTC).

## History
See `docs/progress/` (e.g. `2026-08-10-api-wallet-expiry-surfacing.md`, `2026-09-28-wave1-phase0-safety.md`,
`2026-10-07-t1-close.md`, `2026-12-22-hl-entry-recovery.md`, `2026-12-22-hl-parity-wave1.md`, `2026-12-22-hl-parity-wave2.md`,
`2026-12-22-hl-parity-wave3.md`, `2026-12-23-hl-parity-wave4.md` = START, `2026-12-23-hl-unified-accounts.md`).
