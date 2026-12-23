# Account, billing and access fixes: plan B (attacker's view), 2026-12-23

Read from code only: HL follower `claude/hl-entry-recovery` @ 3400fa1 (**HL**), Kraken follower `main` @ 872fa7c (**KR**, live). Nothing was run
against a service. `FE` = follower_endpoints.py, `BS` = billing_service_30day.py, `BE` = billing_endpoints_30day.py, `AD` = admin_dashboard.py.
Written without reading the other plan. "Key" = the customer's `nk_` service key.

## 1. What decides whether a customer gets trades
The trade queries need: `agent_active`, `credentials_set`, `access_granted`, and no overdue invoice (`pending_invoice_id` NULL, or no due date, or due
date in the future). HL hosted_trading_loop.py:978-986 (ADA), :346-347 (hold); KR :514-521, :231-234. **This gate is sound; leave it alone (HL's is
hash-pinned).** So `pending_invoice_id` is the real lock: whoever clears it, or never gets one, trades free.

| Event | access_granted | agent_active | suspension_reason | pending_invoice_* | Where (HL / KR) |
|---|---|---|---|---|---|
| Register | true | false | - | - | FE 1236 / 1264 |
| Setup | **true, any reason** | unchanged | **cleared** | unchanged | FE 1437-1440 / 1464-1467 |
| Start / Stop | unchanged | true / false, **no checks** | unchanged | unchanged | FE 1601, 1555 / 1595, 1549 |
| Cycle end with profit | - | - | - | set, due +7 days | BS 293-303 both |
| Overdue job, every 6 h, only invoices with status `pending` | **stays true** | false | `Unpaid invoice - agent paused` | stays | BS 584-606 |
| `GET /api/users/verify` while overdue | **false** | unchanged | **overwritten: `Monthly fee overdue`** | stays | FE 1283-1287 / 1311-1315 |
| New webhook, paid | true only for the "agent paused" reason | same | same | **always cleared, whichever invoice was paid** | BS 505-529 |
| New webhook, failed/expired | - | - | - | stays; invoice becomes `expired` | BS 545-551 |
| Legacy webhook, paid | true | unchanged | cleared | cleared | FE 1773-1780 / 1767-1774 |
| Admin waive | unchanged | unchanged | unchanged | cleared, then **500** (see A12) | main 1293-1316 / 1518-1541 |
| Admin restore | true | true | cleared | stays (still blocked if overdue) | main 1342-1350 / 1567-1575 |
| HL key expired | - | false | - | - | api_expiry_service.py:296-301 |

Two corrections to the brief. (1) Start or Setup after an overdue pause does **not** bring trades back while the invoice is pending; it only shows
"Agent Active", which is false. The harm in Setup is undoing a manual suspension and wiping the reason the abuse check reads. (2) Open trades do not
depend on any of these columns: monitor and guardian select by row (HL position_monitor.py:781-783, position_guardian.py:173-181; KR
position_monitor.py:820-822, position_guardian.py:108-117), and CLOSE jobs run for unpaid users unless `CLOSE_SKIP_INACTIVE_USERS=1`. No fix touches them.

## 2. Attack sequences (all from code)
### Anonymous
- **A1. KR admin takeover, LIVE, worst item.** `POST /api/log-error {"api_key":"x","error_type":"<img src=x onerror=...>","error_message":"m"}`: no
  login (KR FE 1895). `error_type` is printed unescaped (KR AD 830, 834; `api_key` at 840) and the page carries the admin password in its script
  (KR AD 1722). When the owner opens `/admin`, the script reads the password. Then: waive, restore, set tier `team` (0%), or
  `POST /admin/reset-database`. 100 characters is enough for a script loader. HL already escapes this (HL AD 859-869).
- **A2. Steal a customer's key with one link, both.** `/dashboard?key=';<script code>//`: the parameter goes raw into an attribute and a script string
  (HL main 2783, 3723; KR 2995, 3931). The page keeps the real key in `localStorage.apiKey` (HL 3881, KR 4051). One click by a logged-in customer
  gives it away. With it: read their data, stop their agent, run A5 against their bill, or save the attacker's own exchange keys in their account (the
  victim is billed). Exchange keys are never returned.
- **A3. Clear any invoice if `COINBASE_WEBHOOK_SECRET` is unset, both.** `POST /api/payments/webhook {"event":{"type":"charge:confirmed","data":{"id":"x",
  "metadata":{"user_id":"7"}}}}` (HL FE 1731-1782, KR 1725-1776). Clears the lock, restores access, adds to `total_fees_paid`. IDs are small integers.
  With the secret set it cannot be forged, but a genuine event only passes if Coinbase's bytes equal Python's `json.dumps`, and the refusal is
  answered with **200**, so Coinbase never retries and a paying customer stays locked.
- **A4. Free signals, both. Avoids paying completely.** `POST /api/users/register`, then `GET /api/latest-signal` with the mailed key every 10 s:
  entry, stop, target, leverage and risk. Every account with access gets deliveries (HL FE 472-478), and the endpoint checks only `access_granted`
  (HL 735, KR 767), not setup, agent or invoice. A bot on another account trades them; we never see a trade, so there is never a bill. A **paused**
  customer can do it too, because the pause leaves `access_granted` true. No caller in either repo or in the master.
- **A4b.** `GET /test-email` mails the owner without a login (HL main 507, KR 542); looping it can use up the mail quota invoices and alarms share.
### Customer (paying, unpaid or suspended)
- **A5. Erase the bill, both.** `POST /api/report-pnl` with `"profit_usd": -99999` on day 29 (HL FE 1161, KR 1189): cycle ends at a loss, no invoice, new
  cycle at 0. It also writes a trade row, so the accuracy check (BS 999-1014) sees no difference.
- **A6. Never pay by changing e-mail, HL.** Day 29, in profit: stop the agent, register a second e-mail, approve a new API wallet, set up the **same** main
  wallet. `check_wallet_abuse` (FE 243-269) sees no invoice yet, so it passes. The first account is invoiced on day 30 and ignored.
- **A7. Same, after the invoice, HL.** The check counts only `pending`/`overdue`. When Coinbase reports the unpaid charge failed/expired, the invoice
  becomes `expired`; the overdue job skips it (BS 584), so no pause and no "unpaid" reason either. Second e-mail, same wallet: accepted.
- **A8. Same on KR, and there the check practically never works, LIVE.** The "account ID" is a hash of the 50 latest fills, open orders and **balances**
  (KR FE 106-183), so it changes with every trade. The check needs an exact match (KR FE 222). A customer who owes money registers again with the
  same Kraken account and trades.
- **A9. Swap Kraken keys during a winning trade, KR.** `POST /api/setup-agent` has no open-trade check (KR FE 1378-1481). After our next restart (clients are
  cached until then, KR position_monitor.py:246) the monitor looks at the new, empty account: no exit price, row becomes `needs_review`, nothing billed
  (:1410-1418). If that account has its own ADA trades, *their* result is recorded instead. HL already refuses this (FE 1400).
- **A10. Undo a manual suspension, both.** Access false for any reason: `POST /api/setup-agent` with valid keys, then `/api/start-agent`: trading again.
- **A11. Read another customer's e-mail, both, low.** Setup's 403 quotes it (HL FE 265, KR 244). The caller must already control that wallet/account.
### No attacker needed: honest customers who get stuck (must be fixed in the same release)
- **H1.** Overdue, something calls `/api/users/verify`, customer pays: the reason no longer matches, so access stays **false** (BS 512-527). Today Setup
  rescues them. **Closing A10 alone would lock out paid customers for good.**
- **H2.** Payment is written in three separate commits (BS 490-529). A crash after the first leaves "invoice paid, customer locked", and each retry is
  skipped as a duplicate (BS 480). Two events at once can also add the fee twice.
- **H3.** Once a charge has expired there is no way to pay: the old link is dead and `/api/pay` only says "Invoice already exists" (HL FE 1649).
- **H4. KR:** a customer who renews keys and deletes the old ones has an open trade that monitor and guardian keep checking with the **dead** key until a
  restart (KR position_monitor.py:246, position_guardian.py:341).
- **A12.** Waive uses `UPDATE ... ORDER BY ... LIMIT`, invalid in Postgres: the lock is cleared, then it answers 500. The waived charge can still be paid,
  and paying it later clears a newer, larger invoice (BS 505-529 never compares ids).
- **A13. Missing variables.** `COINBASE_COMMERCE_API_KEY` unset: no invoice, the customer keeps trading, and one extra `billing_cycles` row is committed every
  hour (BS 261, 288). `COINBASE_WEBHOOK_SECRET` unset: A3 is open, and the good webhook rejects real payments in production (BE 47-51). `ADMIN_PASSWORD`,
  `MASTER_API_KEY`, `CREDENTIALS_ENCRYPTION_KEY` unset: fail closed already.

## 3. Fixes (smallest that closes each)
New file `billing_access.py`, byte-identical in both repos and added to both gates' shared list. Pure helpers, no I/O:
`BILLING_REASONS = ('Unpaid invoice - agent paused', 'Monthly fee overdue')`; `is_overdue(user, now)` (same rule as the trade SQL);
`restore_if_paid(user)`: only when `pending_invoice_id` is NULL **and** the reason is in `BILLING_REASONS`, set access true and clear reason and date.
### Release 1: close the open doors (KR first, it is live)
- **F1 (A1)** KR `AD.generate_admin_html`: copy HL's `_esc` and use it on every database text (error_type, api_key, e-mails, symbol, side).
- **F2 (A2)** `portfolio_dashboard`, both: stop putting the key in the HTML; the script gets it as in F9. Until F9 ships: render the key only if it fully
  matches `nk_[A-Za-z0-9_-]+`, else an empty string.
- **F3 (A3, H2)** Legacy `coinbase_webhook`: take the raw `Request` and call one shared handler with `BE`'s webhook. Same raw-byte signature check, same
  `process_webhook_payment`. Keep the URL, as Coinbase may be pointed at it. Errors answer 401/500, not 200. `verify_coinbase_signature`: no secret means
  refuse, everywhere; remove the "invalid signature in dev: allowing" branch (BE 84-88).
- **F4 (A5)** `report_pnl`: answer 410 and write nothing. The monitors write trades themselves.
- **F5 (A4)** `get_latest_signal`: answer 410 (owner decision 1). `broadcast_*`, the delivery rows and the trading loop stay as they are.
- **F6 (A11)** Abuse messages: no e-mail and no amount. "This account is already linked to another Nike Rocket account with an open balance. Log in to that
  account to pay, or contact support."
- **F7 (A4b)** `/test-email` requires the admin password.
### Release 2: the suspension lifecycle (one release; the parts depend on each other)
- **F8a (H1, H2, A12)** `BS.process_webhook_payment`, one transaction: `UPDATE billing_invoices SET status='paid' ... WHERE coinbase_charge_id=$1 AND
  status <> 'paid' RETURNING` (fee added only when this returns a row); lock the user row; clear `pending_*` only if the paid charge **is** the pending one or
  has the same `billing_cycle_id`; then restore for **both** billing reasons. An already-paid charge that is still the pending one is cleared too (heals H2).
  Paid but not matching: record it, raise `PAYMENT_NOT_MATCHED`, clear nothing.
- **F8b (A7)** Failed/expired changes only `pending` invoices. `check_overdue_invoices` handles `pending` **and** `expired`, so the pause and mail happen.
- **F8c (H3)** New `BS.payment_link(user_id)`: returns the live link, or, past `expires_at`, makes a new charge for the same cycle and amount with the due date
  unchanged. Used by `/api/pay`, the reminder and pause mails, and Start's refusal. Paying either charge of a cycle settles it (F8a). Drop the legacy
  charge-making code in `/api/pay`; it puts the whole key in Coinbase metadata (HL FE 1677).
- **F8d (A10)** `setup_agent`: never set access or reason; call `restore_if_paid`. Always store a proven key, overdue or suspended, so HL renewal during an open
  trade is unchanged. If still blocked, return the existing `warning` field: "Your key is saved. New trades start when your invoice is paid." KR
  `setup.html` needs HL's `warningBox`.
- **F8e** `start_agent`: `restore_if_paid` first. If overdue or access is false: `{"status":"error","message":...}` with HTTP 200 (the dashboard already shows
  `message`), including the payment link when it is about money; `agent_active` is not touched. Stop is unchanged.
- **F8f (H1)** `verify_user`: read-only. Report `access_granted = user.access_granted and not is_overdue`; write nothing.
- **F8g (A12)** `admin_waive_invoice`: one transaction; waive the cycle by `invoice_id`, mark the invoice `waived`, run the restore rule.
- **F8h (A13)** `_end_billing_cycle`: when no invoice could be made, raise inside the transaction so the cycle row rolls back; `check_all_cycles` already logs
  the error. Profit is kept and billed once Coinbase works.
### Release 3: one exchange account, one bill
- **F10 HL (A6, A7)** `check_wallet_abuse`: look at **all** other accounts with `credentials_set` and the same wallet. Refuse when one has a pending invoice id, or
  `current_cycle_profit > 0` on a tier with a fee, or an open/needs_recovery row. Use `pending_invoice_id`, not invoice statuses, so paid and waived
  customers are never refused. A same-wallet renewal keeps skipping this check.
- **F10 KR (A8)** Replace the hash. The new key's fills (`privateGetFills`) and open orders are matched against ids we already hold for **other** customers:
  `position_fills.fill_id`, and entry/SL/TP ids in `open_positions`. A match means the same Kraken account; then the HL rule applies. No migration, no
  backfill. Unreadable fills: 503 "nothing was changed", never "no match". Stop writing the hash (`update_user_fingerprint`).
- **F11 KR (A9)** `setup_agent` with an open/needs_recovery row: accept only if a recorded entry, SL or TP id of that row is among the new key's orders or fills (same
  account). Otherwise 409 with HL's "open trade" text. A genuine renewal passes. A row with no usable id needs support, and raises an alarm.
- **F12 KR (H4)** Client caches in loop, monitor and guardian: store the encrypted credentials beside the client and rebuild when they change, as HL does (HL
  position_monitor.py:575-597). Ship F11 and F12 together: F12 alone makes A9 work without waiting for a restart.
### Release 4: the key leaves the address bar (F9)
- `GET /dashboard?key=K` and `/setup?key=K`, `/login?key=K`: if K matches the F2 pattern, 303 to the same path with `#key=K` (keep `payment=`), otherwise 303 to the
  bare path. Headers `Cache-Control: no-store`, `Referrer-Policy: no-referrer`. A `#` part is never sent to a server.
- First script in each page: read `#key=`, save to `localStorage.apiKey`, `history.replaceState` to the bare path, then continue; no `#key=`: use the saved key.
  Old e-mail links therefore still log customers in. Logout already clears it.
- Dashboard and setup links become plain `/setup` and `/dashboard`; Start's redirect too (HL FE 1597, KR 1591). login.html and setup.html save the key instead of
  putting it in the URL.
- All dashboard calls send `X-API-Key`. CSV downloads use fetch + header, then a blob link. Server: `monthly-csv`, KR `yearly-csv`, `/api/billing/status` and
  `/cycles` accept the header with `key` optional; the header wins; `?key=` keeps working.
- New e-mails use `/dashboard#key=` and `/setup#key=` (email_service.py:35-36, 203-204; BS 664, 857, 919).
- Coinbase: `redirect_url`/`cancel_url` = `/dashboard?payment=success|canceled`; remove `api_key` from metadata (BS 381, 388-389).
- HL CLAUDE.md gotcha 1 changes: the dashboard f-string then has no interpolation at all; the render test must assert that.

**Still exposed afterwards:** an old `?key=` link reaches Railway's request log once per click, and the browser may keep the first address; keys sit in customers'
mailboxes and `localStorage`; keys already sent to Coinbase stay there; the key never expires and cannot be replaced; the admin password is still in admin URLs and
the admin page; a phishing link `/setup#key=<attacker's key>` can make a victim save exchange keys into the attacker's account (possible today with `?key=`). Free
riding that code cannot stop: moving funds to a fresh HL wallet, a second person's Kraken account, copying our visible trades by hand, and on KR pushing our fills out
of the recent-fills window with many own trades.

## 4. Failing-first tests
SQLite + TestClient harness: HL `tests/test_setup_and_broadcast.py`, KR `tests/test_master_close.py::_api`. New file per repo `tests/test_account_billing.py`, in the
gate. `BS` uses Postgres SQL, so F8a/b/c/g/h go in `tests/test_billing_sql_pg.py` on a real Postgres 17, and must be run before each release.
- F1: `<img onerror>` in every text field; none appears unescaped. F2/F9: `?key=';alert(1)//` never appears in the body; `?key=nk_x` gives 303 to `#key=nk_x`;
  page source has no `?key=`; no Coinbase payload contains any part of the key.
- F3: unsigned, wrongly signed and secret-unset are refused on **both** URLs with the user row unchanged; a correctly signed compact body is processed on both.
- F4/F5: 410 and no changed column, also for `profit_usd` negative and NaN. F6: the other e-mail is not in the reply.
- F8 matrix: {agent paused, monthly fee, manual reason, NULL reason} x {pending overdue, pending not due, none} x {setup, start, verify, webhook}. Only paid billing
  suspensions are restored. Named cases: overdue, verify, pay: access is back; crash between steps, then retry: restored, fee added once; both events at
  once: one fee; old waived charge paid while a new one is pending: the new one stays; expired then reissued, either link paid: restored.
- Open trade safety: a suspended, overdue user with an open row is still returned by the monitor, guardian and CLOSE-job queries; HL renewal for that user returns 200
  and stores the key.
- F10: other account in profit, invoice pending, expired: refused; paid, waived or in loss: allowed. KR: overlap found through one shared fill id; fills error: 503.
- F11/F12: same-account renewal with an open trade is accepted; other account 409; after renewal all three clients use the new key without a restart.

## 5. Rollout
1. **Before opening KR `/admin` again**, owner runs read-only SQL: `SELECT id, error_type FROM error_logs WHERE error_type ~ '[<>]' OR api_key ~ '[<>]'`. Any hit:
   change `ADMIN_PASSWORD` after F1 is live.
2. Confirm on Railway, both services: `COINBASE_WEBHOOK_SECRET`, `COINBASE_COMMERCE_API_KEY`, `ADMIN_PASSWORD` exist (names only), and which webhook URL Coinbase calls.
   Setting the secret, if missing, closes A3 today without a deploy.
3. Read-only counts: users by `access_granted`/`suspension_reason`; access false with a NULL or other reason (F8d will no longer rescue them; restore by hand
   first); invoices `expired`; two accounts on one wallet; `trades` with `exit_type IS NULL` (A5 traces, also produced by reconciliation).
4. KR has no code that creates `billing_invoices`/`billing_cycles`: check the live columns F8 uses (`billing_cycle_id`, `expires_at`, `status`) first.
5. Order: Release 1 KR, then HL; Release 2; 3; 4. No migration anywhere. Each release can be rolled back by redeploying the previous commit.
**What a paying Kraken customer notices.** R1: nothing, unless they run their own bot on `/api/latest-signal`. R2: Start on an overdue account shows a payment link instead
of a false "Agent started"; a dead payment link can be renewed; paying always resumes trading. R3: changing to a *different* Kraken account waits until the open
trade closes; renewing a key works at once. R4: the key disappears from the address bar, old links still work, and the browser stays logged in until Logout
(new: matters on a shared computer).

## 6. Owner decisions
1. **`/api/latest-signal`: close it, or limit it to paying customers with an active agent?** Recommend close (410). Limiting it still hands signals to a bot we cannot bill.
   Check the request logs first for anyone using it.
2. **Refuse a second account on the same wallet/Kraken account while the first owes money, has unbilled profit or has an open trade?** Recommend yes. Rare honest
   cases (lost mailbox) go through support.
3. **Past use of `report-pnl`:** if step 5.3 finds entries, bill back or only stop it? Recommend stop it, look at each case, no automatic back-billing.
4. **Replace keys that were already sent to Coinbase?** Recommend no: it would break every old e-mail link, and only Coinbase and our merchant account hold them.
