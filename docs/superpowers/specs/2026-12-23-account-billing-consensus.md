# Account, billing and access fixes: consensus build spec (2026-12-23)

Merges plans A (`plans/2026-12-23-account-billing-fixes.md`) and B (`...-fixes-B.md`), each claim checked in code by the plan judge.
**HL** = `C:/Users/loopy/hl-entry-recovery` @ 3400fa1 (not live). **KR** = `C:/Users/loopy/kraken-nike-rocket-api` @ 872fa7c (LIVE).
Line numbers are for those commits. FE = `follower_endpoints.py`, BS = `billing_service_30day.py`, BE = `billing_endpoints_30day.py`.
Nothing was run and no live setting was seen. No DB migration anywhere. Builders make no design decisions: if the code does not fit, stop and ask.
## 1. Rules that stand
- An unpaid or suspended customer's OPEN trade is still protected and closed. Do not touch the monitor/guardian row queries, CLOSE jobs or entry SQL
  (HL's is hash-pinned). HL same-wallet key renewal always stores a proven key.
- Old `?key=` links keep working. Recorded trades, profits and fees are not changed.
- The real payment lock is in the entry SQL: `pending_invoice_id` set AND due date passed = no new trades (HL hosted_trading_loop 347, 984; KR 234, 479, 520).
- All work stays on branches. Pushing a follower's `main` deploys it: owner's yes first.
- `main.py` holds an e-mail address and a hook refuses shell commands on it: use Read/Grep/Edit there.
## 2. What is fixed
| # | Hole (verified) | HL | KR | Fix |
|---|---|---|---|---|
| 1 | `/api/report-pnl`: a customer writes any profit, also negative, to their own bill | FE 1114 | FE 1142 | 3.1 |
| 2 | `/api/latest-signal`: any free sign-up reads every live signal, even when paused for non-payment | FE 717 | FE 749 | 3.1 |
| 3 | `/api/mark-signal-failed` + `/api/failed-signals`: same leak by another door (own delivery ids can be guessed) | FE 949 | FE 979 | 3.1 |
| 4 | Legacy webhook accepts unsigned "paid" events when the secret is unset; answers 200 on errors | FE 1717 | FE 1711 | 3.2 |
| 5 | Setup lifts any suspension; Start says "started" for customers who cannot trade | FE 1437, 1572 | FE 1464, 1566 | 3.4 |
| 6 | Verify overwrites the reason, so a customer who then pays stays locked out | FE 1283 | FE 1311 | 3.4 |
| 7 | Payment = 3 separate commits; a crash leaves "paid but locked"; two events can count the fee twice; paying any old invoice clears a newer one | BS 480-529 | same | 3.3 |
| 8 | Admin waive clears the lock, then answers 500 (`UPDATE ... ORDER BY ... LIMIT` is not valid Postgres) and leaves the suspension | main 1310 | main 1535 | 3.3 |
| 9 | When no invoice can be made: one extra `billing_cycles` row every hour, and a planned fee tier is applied too early | BS 272-328 | same | 3.3 |
| 10 | 403 text gives out another customer's e-mail and debt | FE 265 | FE 244 | 3.5 |
| 11 | Unpaid check looks at invoice status: misses `expired`, and wrongly refuses after a waive | FE 243 | FE 206 | 3.5 |
| 12 | Unpaid check never matches: the "account id" hashes fills, orders and balances, so it changes with every trade | - | FE 74-183 | 3.6 |
| 13 | Swapping to another Kraken account during an open trade loses that trade's profit from the bill | refused already | FE 1378 | 3.6 |
| 14 | After a key renewal the monitor, guardian and loop keep the OLD key until a restart: an open trade can go unprotected | done already | 3 files | 3.7 |
| 15 | `/api/my-errors`, `/api/agent-logs` never check the key (`X-API-Key: system` or `7` works) | FE 1970, 2009 | FE 1964, 2003 | 3.8 |
| 16 | `/test-email` is open to anyone and shows the owner's address | main 507 | main 542 | 4.3 |
| 17 | Script injection through `/dashboard?key=` steals the stored key | main 1899, 2783, 3723 | hotfix | 4.1 |
| 18 | Service key in page addresses, API addresses, e-mails and Coinbase data | section 4 | section 4 | 4 |

**Rejected or cut:**
- A: "access off with no reason = restore automatically": it lets a customer undo a suspension made by hand. Section 7 counts those accounts first.
- A: verify keeps writing a suspension. B's read-only verify is smaller, and the entry SQL already blocks trading.
- A: "do not refuse key changes on KR, a dead key could not be renewed". B's test by recorded order ids solves that.
- B: new payment link through Coinbase Commerce (F8c), and pausing `expired` invoices (F8b): see owner decision 1; no money hole, entries stop at the due date anyway.
- B: 303 redirect to `#key=`: the old link is in the request log either way, and A's page script does the same job.
- B: new shared file `billing_access.py`: one method on `User` is enough.
- A: Referrer-Policy header, header-first reading in `open-positions`, header support in `/api/billing/status|cycles` (nothing calls them): hardening.
- B's A1 and A's 7 (KR `/admin`): real, fixed by the hotfix. HL `/admin` already escapes. A's `nike_` trades query as a deploy gate: 30 days without a POST.
## 3. Backend (builder A)
### 3.1 Retired endpoints (both)
`report_pnl`, `get_latest_signal`, `mark_signal_failed`: keep the routes; replace each with a no-argument handler, no key check, no DB:
`raise HTTPException(status_code=410, detail=MSG_RETIRED)`. `MSG_RETIRED = "This endpoint is retired. Trading runs on our servers."`
Delete `TradeReport`. Leave acknowledge, confirm-execution, failed-signals (list) and retry as they are.
### 3.2 Coinbase webhook (both)
- BE `verify_coinbase_signature`: no secret -> `False` everywhere. Compare bytes: `hmac.compare_digest(expected.encode(), (signature or '').encode())`.
- BE `coinbase_webhook`: first `if not COINBASE_WEBHOOK_SECRET:` log an error and raise 503 `"Webhook not configured"`. Bad signature -> 401 always. Remove the dev
  bypass and the `is_production` import. JSON that is not an object, or whose `event` or `data` is not an object -> 400. Do not catch processing errors: a 500 makes Coinbase retry.
- FE legacy route `/api/payments/webhook` stays as an address only (Coinbase may be pointed at it):
  `async def coinbase_webhook_legacy(request: Request): from billing_endpoints_30day import coinbase_webhook; return await coinbase_webhook(request)`. Delete the old body.
- FE `/api/pay/{api_key}`: keep both existing replies. Delete everything after them that creates a Coinbase charge (it sends the whole key and e-mail) and return
  `{"message": "Your invoice is not ready yet. Please contact support.", "amount": pending_amount}`.
- Remove from FE what grep then shows unused (`COINBASE_WEBHOOK_SECRET`, `COINBASE_API_KEY`, `Payment`, `hashlib`).
### 3.3 `billing_service_30day.py` (both; the changed methods are identical text)
Class constant `BILLING_REASONS_SQL = "('Unpaid invoice - agent paused', 'Monthly fee overdue')"`.
- **`_settle(conn, user_id)`**, new: one UPDATE on `follower_users`, used by payment and waive. Sets `pending_invoice_id = NULL, pending_invoice_amount = 0, invoice_due_date = NULL`;
`agent_active` = true only when the reason is `'Unpaid invoice - agent paused'` (as today); `access_granted` = true, `suspended_at` = NULL and `suspension_reason` = NULL
when the reason is in `BILLING_REASONS_SQL`; otherwise each keeps its value.
- **`process_webhook_payment`**: keep the lookup and "not found -> False". Remove the early return for `paid`. Paid events, in ONE `async with conn.transaction():`
1. `pending = SELECT pending_invoice_id FROM follower_users WHERE id = $1 FOR UPDATE` (fetchval).
2. `newly = UPDATE billing_invoices SET status='paid', paid_at=CURRENT_TIMESTAMP WHERE coinbase_charge_id=$1 AND COALESCE(status,'') <> 'paid' RETURNING id` (fetchval).
3. If `newly`: the existing `billing_cycles` update, and `total_fees_paid = COALESCE(total_fees_paid, 0) + $1`.
4. If `pending == charge_id`: `_settle`. This also repairs an old "paid but still locked" account when the event is sent again.

  After the commit: confirmation e-mail only if `newly`. If `newly` and `pending != charge_id`: `log_error_to_db(..., "PAYMENT_NOT_MATCHED", ...)` with user id and charge id.
Failed/expired events: `paid` -> return True; the invoice UPDATE gets `AND status = 'pending'`; the cycle UPDATE runs only when that changed a row.
- **`waive_invoice(user_id) -> bool`**, new, one transaction: read `pending_invoice_id` `FOR UPDATE`; none -> False. `_settle`; `UPDATE billing_cycles SET invoice_status='waived'
WHERE invoice_id=$1`; `UPDATE billing_invoices SET status='waived' WHERE coinbase_charge_id=$1 AND COALESCE(status,'') <> 'paid'`; True.
- **`check_overdue_invoices`**: the pause UPDATE gets `AND pending_invoice_id = $2`. If the result is `"UPDATE 0"` (paid meanwhile): `continue`, no mail. The invoice UPDATE gets `AND status = 'pending'`.
- **`_end_billing_cycle`**: `if not invoice_result: raise RuntimeError('invoice not created')` inside the transaction. The cycle row and the tier change roll back, profit is kept and tried
again next hour; `check_all_cycles` already logs it.

**Coinbase payload**: remove `api_key` from `metadata`; `redirect_url`/`cancel_url` = `{BASE_URL}/dashboard?payment=success` / `?payment=canceled`.
### 3.4 Suspension rules (both)
`follower_models.py`, identical in both:
```python
BILLING_REASONS = ('Unpaid invoice - agent paused', 'Monthly fee overdue')

    def refresh_access(self):          # method of User
        """None = may trade; 'unpaid' = an invoice is overdue; 'suspended' = only the admin can lift it.
        Lifts a billing suspension once nothing is overdue. The caller commits."""
        if not self.check_payment_status():
            return 'unpaid'
        if self.suspension_reason in BILLING_REASONS:
            self.access_granted, self.suspended_at, self.suspension_reason = True, None, None
        return None if self.access_granted else 'suspended'
```
- `setup_agent`: replace the "Ensure access is granted" block with `blocked = user.refresh_access()`. The key is ALWAYS stored. When blocked, the 200 reply has
  `agent_status: "paused"`, `note` = the setup text below, and `warning` = that text (HL: after an existing warning, joined with a space).
- `start_agent`: after the `credentials_set` check, `blocked = user.refresh_access()`. When blocked: do not change `agent_active`; commit; return 200
  `{"status": "error", "message": <start text>, "agent_active": bool(user.agent_active), "agent_configured": True}`. The page already shows `message`.
  Not-configured reply: `"redirect": "/setup"`. Stop is unchanged.
- `verify_user`: writes nothing. `ok = user.check_payment_status()`; `access_granted = bool(user.access_granted and ok)`; `suspension_reason` = the stored reason, else
  `'Monthly fee overdue'` when not ok, else the stored value; `None` when access is granted.

**State table** (AG = access_granted, AA = agent_active; "new trades" = entry SQL; closes and protection happen in EVERY state):
| State | AG / AA / reason / pending | Set by | Cleared by | Customer can | New trades |
|---|---|---|---|---|---|
| Running | T / T / - / none | Start | Stop | all | yes |
| Stopped by customer | T / F / - / none | Stop, sign-up; HL key expiry | Start | all | no |
| Invoice not due yet | T / any / - / set, due later | cycle end | payment, waive | all | yes if AA |
| Overdue, job not run yet or invoice `expired` | T / any / - / set, past due | time | payment, waive | renew key, Stop; Start refused | no |
| Overdue, paused | T / F / Unpaid... / set, past due | overdue job | payment or waive (AA back on) | same | no |
| Old verify suspension, unpaid | F / any / Monthly fee... / set, past due | old code only | payment, waive | same | no |
| Billing reason, nothing overdue (old stuck payer) | any / any / billing / none | old verify, old waive | Setup or Start | Start works at once | after Start |
| Suspended by hand | F / any / other or none | owner in the DB | admin restore only | renew key, Stop; Start refused | no |
| Admin restore while overdue | T / T / - / set, past due | admin | payment, waive | Start refused | no, until paid or waived |

**Proof:** new trades need AG and AA and "no overdue pending invoice". `pending_invoice_id` is written only at BS 295 (set), `_settle` (cleared: matching payment or admin waive) and, until
3.2 removes it, the legacy webhook. So nobody who owes can trade. A payer: the matching payment clears `pending` and, for both billing reasons, access; if the overdue job paused them, the
agent is back on too. After the change nothing but the owner sets AG to false. A hand suspension survives payment, Setup, Start and verify.
Tables above were checked against every write of these columns in both repos (FE, BS, main waive/restore, HL `api_expiry_service` 296).
### 3.5 Second account on the same exchange account (both)
`User` method, identical: `def blocks_new_account(self)`: returns `'owes'` if `pending_invoice_id`, or `(current_cycle_profit or 0) > 0 and fee_percentage > 0`; `'suspended'` if
`not access_granted and suspension_reason not in BILLING_REASONS`; else `None`. No invoice-status query any more.
`check_wallet_abuse` (HL) and `check_kraken_account_abuse` (KR) loop over ALL other matching accounts: `'owes'`, or an active row (`_has_active_row`; copy HL FE 197 to KR) -> blocked with
the "owes" text; `'suspended'` -> the "suspended" text. Log lines carry the user id, never the other e-mail. HL: renewal of the stored wallet still skips the check; matching stays case-insensitive.
KR part 1 changes only this rule and the texts; accounts are still found by the old hash, so the check really starts to work in part 2 (3.6).
### 3.6 Which Kraken account is this? (KR only, part 2)
Replace `fetch_kraken_account_uid` with a blocking `_read_kraken_account(api_key, api_secret) -> set[str]`, called through `asyncio.to_thread`: client with `timeout` 10000;
`fetch_balance()`, `fetch_my_trades(limit=100)`, `fetch_open_orders()`. Returns every non-empty trade `id`, trade `order` and open-order `id` as str (the monitor records fills with the same call,
position_monitor 720-740, so the ids match). `ccxt.AuthenticationError` -> HTTP 400 `MSG_BAD_KEY`; any other error -> HTTP 503 `MSG_UNREADABLE`. Never "no match". No exception text in replies or logs.
Setup order:
1. `ids = await asyncio.to_thread(...)`.
2. If the user has an `open`/`needs_recovery` row: `ids` must contain an `entry_order_id`, `sl_order_id` or `tp_order_id` of one of THOSE rows (not of older trades: an earlier account of the
   same user must not pass). Match -> same account: skip step 3 and store. No match -> 409 `MSG_OPEN_TRADE`.
3. No active row: other users whose `position_fills.fill_id` / `kraken_order_id`, or `open_positions` entry/SL/TP id, is in `ids` -> 3.5. Use `text()` with `bindparam('ids', expanding=True)`.
4. Just before storing, look for an active row again; one that appeared since step 2 -> 409.
Stop writing `user.kraken_account_id` in setup. Leave the column, the monitor's fingerprint and the admin display alone (display only).
Limit: a customer who pushes our fills out of their last 100 trades is not recognised.
### 3.7 Use a renewed key at once (KR only, part 2, builder B; ship with 3.6, because alone it makes hole 13 faster)
`hosted_trading_loop.get_or_create_exchange`, `position_monitor.get_exchange`, `position_guardian._exchange_for/_get_exchange`: next to `active_exchanges` keep `self._exchange_creds = {}` =
`(key, secret)` used to build each cached client (encrypted values where the caller has them, otherwise the decrypted ones it is given). If a cached client HAS an entry there and it differs from the
current pair, drop the client (guardian: also drop the key from `_markets_loaded`) and build a new one. No entry, or credentials missing in the caller's dict -> keep the cached client (tests put fakes there directly).
### 3.8 Error and log reads (both)
`get_agent_logs`, `get_my_errors`: replace the header parameter with `user: User = Depends(verify_user_key)` and query with `user.api_key`. Leave HL's wrong column name alone.
### 3.9 Links and CSV (both)
- `email_service.py` 35, 36, 203, 204 and BS 664, 857, 919: `/setup#key=...`, `/dashboard#key=...`.
- `portfolio_api.py` monthly-csv (both) and yearly-csv (KR): `key: str = ""` after the parameters without a default; `key = request.headers.get("X-API-Key") or key`; empty -> 401 `"API key required"`.
## 4. Pages (builder B)
### 4.1 Key out of the address (both)
New `static/key_intake.js`, byte-identical in both repos:
```js
(function () {
  function read() {
    var h = new URLSearchParams(location.hash.slice(1)), q = new URLSearchParams(location.search);
    if (!h.has('key') && !q.has('key')) return '';
    var k = (h.get('key') || q.get('key') || '').trim();
    h.delete('key'); q.delete('key');
    var qs = q.toString(), hs = h.toString();
    history.replaceState(null, '', location.pathname + (qs ? '?' + qs : '') + (hs ? '#' + hs : ''));
    return /^nk_[A-Za-z0-9_-]{1,200}$/.test(k) ? k : '';
  }
  var k = read();
  if (k) { try { localStorage.setItem('apiKey', k); } catch (e) {} }
  window.nrKeyFromUrl = k;
  window.nrKey = function () {
    if (k) return k;
    try { return localStorage.getItem('apiKey') || ''; } catch (e) { return ''; }
  };
  window.addEventListener('hashchange', function () {
    if (new URLSearchParams(location.hash.slice(1)).has('key')) location.reload();
  });
})();
```
`<script src="/static/key_intake.js"></script>` goes right after the charset meta, before any font or style link, in the dashboard, `setup.html` and `login.html`.
- `portfolio_dashboard`: do not read the key at all. `value="{api_key}"` -> `value=""`; `let currentApiKey = '{api_key}'` -> `let currentApiKey = window.nrKey ? window.nrKey() : '';`. This closes
  hole 17 in HL and replaces the hotfix's filter in KR (then remove `import re` if unused). Keep `html = f"""` as an assignment and all doubled braces.
- Links `'/setup?key=' + currentApiKey + '"` -> plain `/setup"`. HL 3766, 3773, 3808, 3830, 3983, 5203, 5215, 5236, 5248; KR 4000, 4153, 5383, 5395. HL pairs 3808/5203 and 3830/5236 stay byte-identical.
- Fetches: drop `key=` and send `headers: {{'X-API-Key': currentApiKey}}`: balance-summary (HL 3898, 4117; KR 4068, 4287), transactions (HL 4343, KR 4513; address starts `?limit=`), equity-curve
  (HL 4389, KR 4559), open-positions (HL 4585, KR 4755). The server already accepts the header on all of them.
- CSV buttons (HL 5419-5432, KR 5566-5579): `async function downloadCsv(path, filename)`: fetch with the header; not ok -> throw; blob -> object URL -> temporary `<a download>` click -> revoke after 1 s;
  on error `alert('Could not download the file. Please try again.')`. Names `trades_<year>_<month>.csv`, `trades_<year>.csv`.
- Built-in fallback login page (HL 1856, KR 2068; not an f-string) and `login.html`: on submit store the trimmed key in `localStorage.apiKey` (try block), then go to `/dashboard`. `login.html` prefills
  from `window.nrKeyFromUrl`.
- `setup.html`: prefill from `window.nrKey()`; after a successful reply store the typed key; redirect and `warningBox` link -> `/dashboard`. KR: copy HL's `warningBox` and `if (data.warning)` branch
  (HL setup.html 514-519, 578-581).
### 4.2 Waive (both)
`admin_waive_invoice`: password check, then `BillingServiceV2(db_pool).waive_invoice(user_id)`. False -> today's "skipped" reply, True -> today's "success" reply. Close the pool in `finally`.
### 4.3 Open pages (both)
`/`: remove the whole `endpoints` block, keep the rest. `/test-email`: `password: str = ""`; `if not admin_password_ok(password): raise HTTPException(401, "Unauthorized")` before the send; reply without `to`.
## 5. Customer texts (exact)
- Start, unpaid: `Your invoice is overdue, so new trades are paused. They can start again once it is paid. Use the link in your invoice e-mail, or contact support.`
- Start, suspended: `Your account is suspended. Please contact support.`
- Setup, unpaid: `Your key is saved. New trades can start again once your overdue invoice is paid.`
- Setup, suspended: `Your key is saved, but your account is suspended. Please contact support.`
- 403 owes: `This wallet is already used by another Nike Rocket account with an unpaid bill, unbilled profit or an open trade. Log in to that account, or contact support.` (KR: `This Kraken account is ...`)
- 403 suspended: `This wallet is linked to a suspended account. Please contact support.` (KR: `This Kraken account is ...`)
- KR `MSG_OPEN_TRADE` (409): `You have an open trade. Wait until it closes before changing Kraken accounts. If this key is for the same account, contact support.`
- KR `MSG_BAD_KEY` (400): `Kraken did not accept this key. Check the key and secret, and that it is a Futures key that can read and trade.`
- KR `MSG_UNREADABLE` (503): `Could not check your key with Kraken. Nothing was changed. Please try again in a minute.`
## 6. Failing-first tests (write, see fail, then fix; register in `tools/run_gates.py` `TESTS`)
**A: `tests/test_account_access.py`** (SQLite + TestClient; harness: HL `test_setup_and_broadcast.py`, KR `test_master_close.py::_api`)
- Three retired routes: 410 with a good key, with none, and with `profit_usd` -99999; user totals and trade count unchanged.
- Matrix {Unpaid, Monthly fee, manual, none} x {overdue, due later, nothing pending} x {setup, start, verify}: AG, AA, reason, text as in 3.4; the key is stored in every setup case; verify never writes.
- Suspension by hand with no reason: Setup and Start do not lift it. HL: overdue user with an open row renews -> 200, stored, warning.
- 403: no `@`, no `$`. Other account with pending id, profit on a paid tier, or open row -> refused; paid, waived, in loss, or `team` with profit -> allowed; the debt is found behind a clean account.
- `X-API-Key: system`, `7`, `unknown` on my-errors and agent-logs -> 404 and no DB connection. `/api/pay` makes no outgoing request.
- KR part 2: overlap through one shared fill id; read error 503; open trade: same account 200 even if another account owes, other account 409, the user's own EARLIER account 409; row opened during the read 409.

**A: `tests/test_payment_webhook.py`** (stub `asyncpg` and `main.get_db_pool` in `sys.modules`; run the real SQL on SQLite through an adapter: `$n` -> `?`, drop `FOR UPDATE`, `transaction()`, asyncpg-style results)
- Both URLs: no secret 503; wrong, missing or non-ASCII signature 401, user unchanged; odd spacing with a correct signature 200 and paid.
- Paid: both billing reasons restored, manual one kept; second event: no fee, no mail; same event on both URLs: one fee; failure between steps rolls all back and the retry completes;
  `paid` + still pending: healed without a fee; old waived charge paid while a newer one is pending: the newer stays, `PAYMENT_NOT_MATCHED`.
- `expired` event changes neither `overdue` nor `paid`; `expired` then confirmed -> restored. Overdue job does not pause a user who paid after the list was read.
- Waive: lock cleared, both statuses `waived`, reason lifted. No invoice created: no cycle row, tier and profit unchanged. Payload contains no `nk_`; mails contain `#key=` and no `?key=`.
- Reasons in BS equal `follower_models.BILLING_REASONS`. CSV routes: header or `?key=` work, neither 401.

**A: `tests/test_billing_sql_pg.py`** (outside the gate; style of HL `test_entry_sql_pg.py`, throwaway Postgres 17): payment, two payments at the same time, waive, overdue, failed invoice. Run once per repo before release.

**B: `tests/test_dashboard_key.py`** (KR: rewrite the hotfix file; HL: new; byte-identical): page is the same for no key, a good key and every hostile key of the hotfix test; no `?key=`/`&key=` in the page;
the intake script comes before the fonts; inline scripts pass `node --check`.
**B: `tests/test_key_not_in_urls.py`** (byte-identical; node): intake with `?key=`, `#key=`, both, `payment=success` kept, bad key removed and not stored, `#funding-help` untouched, blocked storage;
`setup.html`/`login.html` hold no `?key=`; `static/key_intake.js` exists; `/` has no `endpoints`; `/test-email` checks the password before sending; the waive route calls `waive_invoice`.
**B, KR part 2: `tests/test_renewed_key_clients.py`**: in all three classes a changed key builds a new client, the same key does not, a client put in by hand is kept.
**Existing tests to change on purpose:** HL `test_master_close.py` 883-905 (new hash; assert `nk_x` absent); HL `test_setup_and_broadcast.py` `owe()` sets `pending_invoice_id`; KR `test_hold_entry.py` 663, 680 and
HL `test_hold_endpoint.py` 425-437: `latest-signal` is now 410; keep the parts that test something else. HL `conftest.py` + `run_gates.py`: also scrub `COINBASE_WEBHOOK_SECRET`.
## 7. Work packages and rollout
| Package (each repo) | Owns |
|---|---|
| **A backend** | FE, BS, BE, `follower_models.py`, `email_service.py`, `portfolio_api.py`, `tests/conftest.py`, `tools/run_gates.py` (lists B's tests too), `tests/test_account_access.py`, `test_payment_webhook.py`, `test_billing_sql_pg.py`; HL `test_setup_and_broadcast.py`, `test_hold_endpoint.py`; KR `test_hold_entry.py` |
| **B pages** | **`main.py`**, `setup.html`, `login.html`, `static/key_intake.js`, `tests/test_dashboard_key.py`, `test_key_not_in_urls.py`, `CLAUDE.md`, `docs/progress/` note; HL `test_master_close.py`; KR part 2: `hosted_trading_loop.py`, `position_monitor.py`, `position_guardian.py`, `test_renewed_key_clients.py` |

**Byte-identical in both repos:** `static/key_intake.js`, `test_dashboard_key.py`, `test_key_not_in_urls.py`, `test_payment_webhook.py`; the changed BS methods, all of BE, the new `User` code, start/verify/webhook/pay/retired handlers (except
"Hyperliquid"/"Kraken" words), `login.html`. The gate's shared-file list is not extended. CLAUDE.md: HL gotcha 1 (the f-string has no interpolation left), gotcha 4 (`/setup`, no key).

Order:
1. KR hotfix `claude/admin-page-hotfix` (separate). KR work starts from it.
2. HL: A and B on its branch, merge A then B, gate prints `GATES PASS`, Postgres tests, one money-safety review.
3. KR part 1 (all except 3.6, 3.7), same steps. Pages and API depend on each other: one deploy.
4. KR part 2 (3.6 + 3.7 together), own review and deploy: it touches the live trading clients.

Read-only checks by the owner before KR part 1 (names and counts only, never values):
- Railway has `COINBASE_WEBHOOK_SECRET`, `COINBASE_COMMERCE_API_KEY`, `ADMIN_PASSWORD`. A missing webhook secret means hole 4 is open today; setting it closes that at once.
- `SELECT access_granted, suspension_reason, COUNT(*) FROM follower_users GROUP BY 1, 2;` Access off with an empty or unknown reason: decide each by hand; Setup will no longer lift it.
- `SELECT status, COUNT(*), MAX(created_at) FROM billing_invoices GROUP BY 1;` and `SELECT user_id, COUNT(*) FROM billing_cycles WHERE invoice_id IS NULL AND invoice_status IS DISTINCT FROM 'waived' GROUP BY 1;`
  Many rows for one user = invoices have been failing.
- KR code does not create the billing tables: confirm `billing_invoices.status`, `paid_at` and `billing_cycles.invoice_id`, `invoice_status` exist and that no CHECK constraint forbids `'waived'`.

After the deploy: an old `?key=` link logs in and the address clears; both CSV buttons; Start/Stop; an unsigned POST to both webhook URLs gives 401. Rollback = previous build.

**What paying Kraken customers notice.** Part 1: the key leaves the address bar; old links work; the browser stays logged in until Logout (matters on shared computers); Start on an overdue account says why instead of
"started"; paying lifts either billing suspension. Part 2: a renewed key works at once; changing to a DIFFERENT Kraken account waits until the open trade closes; a second account is refused while the first owes.

**Still exposed, accepted:** keys in old e-mails, logs and past Coinbase data stay valid and cannot be replaced yet (own task later); an old link puts the key in one log line; the admin password is still in admin addresses;
moving funds to a new HL wallet, or using someone else's Kraken account, still avoids an old bill.
## 8. Owner decisions (building goes ahead now on the defaults)
1. **How do customers pay?** Several sources, and a search summary of Coinbase's own help page (which could not be opened directly), say Coinbase Commerce closed on 31 March 2026. The code still uses it, and there was no
   payment callback in 30 days, so invoices may be failing. The third check in section 7 shows it. *Recommend:* confirm this first, then a separate task for a new payment provider. *Default:* build this spec as is; unbilled
   profit is kept; a customer who pays another way is unlocked with the admin waive (this does not add to "fees paid").
2. **Refuse a second account on the same wallet/Kraken account while the first has an unpaid bill, unbilled profit or an open trade?** *Recommend and default:* yes. Rare honest cases (lost mailbox) go through support.
3. **Close `/api/latest-signal` for good?** *Recommend and default:* yes. The logs show only scanners; limiting it to payers would still feed bots we cannot bill.
