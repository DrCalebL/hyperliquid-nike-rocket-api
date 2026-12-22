# HL wave 4 (signal sender) build plan, 2026-12-23

Checked by reading masters f58741f1 (worktree `C:/Users/loopy/hl-signal-sender`) and HL 9b73334. Nothing was run, built or deployed.
Parent: `docs/superpowers/specs/2026-12-22-hl-full-parity-spec.md` sections 6 and 9; where they differ, this plan wins.
TD = `tools/t1_deploy.py`, K = `kraken.py`, LFK = `leader_follow_kraken.py`, KHR = `kraken_hold_relay.py`, FE = HL `follower_endpoints.py`.
"The copy" = row `kraken-hl-signal`. "The live bot" = row `kraken-master`.
Safe direction, always: the live bot is never stopped, changed or slowed; a doubt means the copy does not start or does not send.
Not edited: `kraken.py`, `leader_follow_kraken.py`, `kraken_hold_relay.py`, `close_outbox.py`, `rocket_safety.py`, `bracket_guard.py`,
`rocket_t1/`, `rocket_twin/`, lock files, `tools/t1_twin_deploy.py`, the `kraken-master` row.

## 1. Corrections to the spec

| # | Spec text | What the code says | Rule used here |
|---|---|---|---|
| 1 | 4.1 row fields | `env_required` defaults to four names for `kraken.py`, `FOLLOWER_API_URL` included (TD:115, 169). The check sources only the file (TD:1125-1126), so a URL kept in `extra_env` counts as missing and every preflight fails | The row sets `env_required` to the three secret names |
| 2 | 4.1 "own mode-600 file" is enough | The tool never looks at mode or content (TD:1117-1129). Any other line in the file reaches the bot: `KRAKEN_MASTER_EXECUTE`, `LEADER_MIRROR_DIR`, `LEADER_ACCOUNT_FP`, `ROCKET_K1_AUTO_HALT`, `ROCKET_ALARM_WEBHOOK` | Strict file check, clean environment (rules 7, 8) |
| 3 | 4.1 "Why env_file" | True, but a name missing from the file can still be inherited from the ssh session, and the presence check would then pass | `env -i` in both the launcher and the check |
| 4 | 4.1 refusals | Without `--bot`, `--host binance-droplet` or no host at all selects **every** switching row (TD:4479). A live-bot deploy would then also restart the copy, a rollback would hit both | The copy is selected only when named (rule 5) |
| 5 | 4.2 "a rollback broadcasts nothing" | It also ends every pending CLOSE, and the placeholder exits, so the tool reports a failed rollback (TD:3120, 3770-3785) | `--rollback` refused for the copy (rule 6) |
| 6 | (missing) | `s_cron` and `s_alerts` rewrite the crontab even if `crontab -l` failed (TD:1325, 1370). One failed read while installing the copy erases the live bot's and the leader link's lines. `tools/leader_feed_deploy.py:267-271` already guards against this | Same guard in the copy's two scripts (rule 10) |
| 7 | (missing) | Both use `/root/t1_venv`. A rebuild is refused while a process runs from it, unless `--owner-allows-venv-rebuild` (TD:1275, 2888) | The copy never rebuilds; the flag is refused (rules 6, 9) |
| 8 | step 5 "its decisions against kraken-master" | In shadow-t1 the Binance gate does not run (LFK:762, 693) and the copy keeps its own shadow book (K:3922). The live bot logs `NO_TRADE_LEADER_GATE_*` or `NO_TRADE_POSITION_OPEN` instead. Action lists differ normally | Compare only hours where both rows carry `feature_sha256` (4.2b) |
| 9 | step 5 | `--step health` cannot watch 24 h: alone it looks back one hour for `T1_PINS_OK` (TD:3198-3201, 3183), then waits 65 min and fails | Read-only `ps` / `free` and the compare script |
| 10 | step 7 | A trade opened in step 6 is stored with `broadcast` false. A plain restart refuses an open book (TD:2779), the mid-trade flag refuses an unbroadcast one (TD:2377) | Wait until the copy's book is empty |
| 11 | step 7 | Nothing tests key and URL before the first real entry; a 401 there is a missed trade | New read-only `--step wire_check` (rule 11) |
| 12 | step 9 order | Relay enforce before `HOLD_ENABLED=1`: the follower answers 200 `HOLD_DISABLED`, the relay counts it as sent (KHR:387) | `HOLD_ENABLED=1` first, then relay enforce |
| 13 | "Stop switches" | The file `LEADER_FOLLOW_OFF` is **not** one: the mode becomes off (LFK:85), so entries go out without the gate and no leader exit is sent | Runbook warning; use `HALT_NEW_ENTRIES` |
| 14 | step 9, relay in shadow | The relay does not look at `ROCKET_T1_MODE` (LFK:825-845). In shadow-t1 with relay enforce it posts real offers | Any relay value but `off` needs the disable flag gone (rule 3); a deploy that failed after its restart ends halted, and a halt stops offers (KHR:803) |
| 15 | "if it slows the live bot, use the HL host" | The HL host has no Kraken variables to compare with (rule 8) and the row must sit beside the live bot | Not supported by this build: needs its own small plan |

Confirmed as written: distinct process pattern, screen and folder are enough for stop/start; `start_verified=false` blocks every restart
(TD:2972); shadow mode runs the legacy algo; owner decision 4 (lost-close change in `kraken.py`) is still open work before step 10, not here.
The two small `_poll_holds` items of the wave 3 note are done (HL repo 852817d).

## 2. Two rows on one host: every contact point (question 1)

| What the tool does | How it matches | Copy against live bot |
|---|---|---|
| Find, count, stop-wait, health (TD:951-975, 1439-1442, 1499, 1569) | `pgrep -f '[k]raken_nike_rocket.py'` over the whole host | `kraken_hl_signal.py` does not match, nor the reverse. The same file name would block both: a restart waits for the other bot, then `OLD_PROCESS_STILL_RUNNING` **after** quitting its screen |
| Screen quit / start (TD:1428-1447, 1559-1563) | `<pid>.<name>` followed by a space | `kraken-bot` / `kraken-hl-signal`: exact, no overlap |
| Orphans (TD:965-975) | same pattern, parent = own screen | separate |
| Manifest, health, guardian, halt, open-trade probe, mid-trade restore | relative to `workdir` | separate folders; a shared folder would overwrite the live bot's code and book |
| Backup, stage, rollback point (TD:1016, 1062-1064, 1092) | `<root>/<stamp>/<bot>`, `<bot>.pre_t1` | separate by row name |
| Cron lines (TD:1309, 1325, 1339) | `grep -F '# t1_deploy:<name>'`, a substring | separate unless one name starts with the other: rule 2 refuses that. Failed read: correction 6 |
| Foreign cron check (TD:948) | skips any line holding `t1_deploy` | neither row's lines alarm the other |
| Venv (TD:1264-1284) | shared path | correction 7. A later pin change for the live bot is refused while the copy runs: stop the copy first |
| Memory gate (TD:959-964, 2817-2832) | counts every `/root/t1_venv/bin/python -u` | right for the copy. **Reverse effect:** a later live-bot restart needs 600 MB on top of the copy's growth and may be refused; then stop the copy, never pass `--allow-low-memory` |
| Selection (TD:4479) | host and bot name | correction 4 |
| Env (TD:1128, 1388) | `bash -ic` against the file | corrections 1-3 |
| Leader feed, twin and strike tools | mirror folder; `twin_bots` / `strike_bots` of other hosts | no change; both bots only read `/root/leader_feed/mirror` |

## 3. Env and files (questions 2, 3, 4, 5)

**Env of the live bot:** the four names come from `/root/.bashrc` through `bash -ic`, plus its `extra_env`. By accident the copy could
inherit URL, master key, Kraken key and any `ROCKET_*` / `LEADER_*` export. Its cron mailer line sources `/root/.rocket_alerts.env`
(TD:1348), shared on purpose: same mailbox, own `BOT_NAME`. No Discord variable is read by the bot or the mailer.
A second trade for Kraken customers needs the Kraken URL **and** the Kraken master key; rules 3, 7 and 8 each stop it alone.

**Files, all relative to the work folder:** `logs/` (`alarms.jsonl`, `trade_journal.jsonl`, `t1_events_kraken.jsonl`, `close_outbox_kraken.json`,
`close_outbox_hold.json`, `kraken_hold_ids.json`, `t1_stdout.log`, bot logs, cron logs, mailer state and lock), `state/` (book, shadow book,
pending closes, `leader_follow_kraken-t1-ada.json`, `kraken_hold_relay.json`, cache, overlay, clock file), `kraken_tpsl_orders.json`,
`kraken_streak_state.json`, `HALT_NEW_ENTRIES` and the owner's flag files. Proof: K:84-90, 432, 556, 1759; `rocket_safety.py:40-42`;
LFK:109; KHR:49-60; `tools/alarm_mailer.py:61-72`; `tools/t1_overlay_refresh.py:61-62`; `t1_age_lite.py:71`.
Shared: mirror (read), venv (read), crontab, alerts env file (read), backup root, the outside IP (public Binance data read twice an hour).
The Discord bot is on the Binance host and reads Binance logs only. So a halt on the live bot does **not** halt the copy.

**Orders on Kraken:** T1 never orders (`_t1_enter`, K:3995-4042, only broadcasts; T1 with `KRAKEN_MASTER_EXECUTE=1` refuses itself, K:3585).
Three guardian paths can still order when the account holds a position or a reduce-only order: `_execute_plan` (K:1233-1295),
emergency close (K:845), startup orphan sweep (K:933-990). `EXECUTE=0` does not switch them off (K:3166-3175); **only the key does**.
With a read-only key the venue refuses. The bot then retries (up to about 30 s), raises critical `SL_REPAIR_FAILED_CLOSED` /
`GUARDIAN_CLOSE_FAILED` each pass, and may write a local adopted record that blocks the copy's next plain restart. Signals go on: the T1 book
is virtual and guardian errors are caught (K:3533-3537). On the normally flat account nothing of this fires.
The tool cannot prove that a key is read-only without trying an order. It proves the key is not the live bot's (rule 8); the owner checks
the permission on Kraken's page. A key that cannot read gives `read_ok=False`, and the start fails after 15 min (TD:667, 3145).

**Two relays:** own state, ids and outbox per folder, one URL each. They clash only if state is copied or URLs are equal. HL also answers
409 to a second id for one Binance hold. The follower sees one sender.

## 4. Tasks, masters repo (one Sonnet builder, in this order, one commit each)
Rules: `C:/Users/loopy/hl-entry-recovery/gate_logs/builder_rules.md`. Failing test first. No network, no ssh, no `--yes-deploy`.

### 4.1a Config row and config refusals
Files: `deploy/t1_hosts.json`, TD, new `tests/test_hl_signal_deploy.py`, `tests/test_t1_deploy.py`, `tests/test_leader_deploy_tools.py`.
- Row, **last** in `binance-droplet`'s `bots` (tests use list positions). `venue`, `repo_file`, `tpsl_files`, `state_files`, `t1_book_files`,
  `events_file`, `start_stdin` and `leader` equal the `kraken-master` row. Different:

```json
{"name": "kraken-hl-signal", "signal_copy_of": "kraken-master", "run": true, "switch_to_t1": true, "screen": "kraken-hl-signal",
 "live_file": "kraken_hl_signal.py", "workdir": "/root/kraken_rocket_hl", "env_source": "env_file",
 "env_file": "/root/kraken_rocket_hl/.env_hl_signal", "start_verified": false,
 "env_required": ["KRAKEN_API_KEY", "KRAKEN_API_SECRET", "MASTER_API_KEY"],
 "extra_env": {"FOLLOWER_API_URL": "https://hyperliquid-nike-rocket-api-production.up.railway.app", "KRAKEN_MASTER_EXECUTE": "0",
  "ROCKET_GUARDIAN_MODE_KRAKEN": "enforce", "LEADER_FOLLOW": "enforce", "LEADER_FOLLOWERS_ACCEPT_LEADER_EXIT": "1",
  "LEADER_HOLD_RELAY": "off", "ROCKET_DISABLE_BROADCAST": "1"}}
```
Every refusal text starts with its code. Config refusals (`validate_config`, exit 2 before any connection):
1. `KHL_ROW_UNMARKED`: a second `run=true` row with `repo_file` `kraken.py` and no `signal_copy_of`; or `signal_copy_of` naming a row that is
   missing, on another host, itself a copy, not `run=true`, or not `env_source=bashrc`. A forgotten marker refuses.
2. `KHL_HOST_CLASH`: for each `kind` t1 row against every other row of its host, `twin_bots` and `strike_bots` included: equal work folder,
   either process pattern matching the other's `live_file`, equal screen, or one name a prefix of the other within `bots`. The copy's
   folder may also not lie inside another's or contain it. (`binance1` and `discord-bot` share a folder on purpose: skip `kind` discord.)
3. `KHL_ENV_NAMES`: the copy's `extra_env` holds exactly the names above; only `ROCKET_DISABLE_BROADCAST` may be absent, and if present it is
   `1`. Fixed values: `KRAKEN_MASTER_EXECUTE` 0, guardian and `LEADER_FOLLOW` enforce, accept flag 1. Relay `off|observe|enforce`, but
   not `observe` or `enforce` while the disable flag is present. `env_required` is exactly the three names; `env_source` is `env_file`.
4. `KHL_URL`: the URL equals the constant `HL_FOLLOWER_URL` in TD, character for character (a list of one, so the Kraken address, `http`,
   a trailing slash or a typo all refuse; tests name the Kraken follower's and the vault dashboard's addresses, both
   of which differ from the right one by a few letters). `FOLLOWER_API_URL` in any other row's `extra_env` refuses. `KHL_ROW_SHAPE`: a field that must
   equal the live row's does not, or `legacy_workdir` / `opaque_copy` is set.
- Tests first: one per refusal; the shipped file loads; the `kraken-master` row equals its canonical JSON sha256 taken at f58741f1; every rendered
  script and launcher of `kraken-master` (all modes, a fixed stamp) equals its sha256 taken with the old TD.
- Expected edits in old tests, only to name the new row: `test_t1_deploy.py` 188-194, 439, 1003-1020 and 1108-1112 (bashrc-only rows), 1165-1168,
  2690-2693; `test_leader_deploy_tools.py` 129-141. Any other old test that fails is a finding, not an edit.

### 4.1b Run-time refusals, env check, launcher
Files: TD, `tests/test_hl_signal_deploy.py`, `tests/test_t1_deploy.py` (`FakeRemote` learns the new scripts).
5. `KHL_NEEDS_BOT`: without `--bot kraken-hl-signal` the copy is dropped from the selection and the plan prints an EXCLUDED line, as for the
   Discord bot. The copy named by `--host` alone never runs. All other rows behave as today.
6. For the copy, exit 2 before any connection: `KHL_MODE_SHADOW` (`--mode shadow` **typed**, also with `--owner-says-legacy-in-port`; a
   `--step` without `--mode` only defaults to that word, TD:4457, and must pass); `KHL_NO_ROLLBACK` (`--rollback`); `KHL_FLAG` (`--owner-allows-venv-rebuild`, `--allow-low-memory`, `--allow-foreign-cron`).
7. `KHL_ENV_FILE`, in `env_problems`, before the presence check: a regular file (no link), owner root, mode 600; each line is blank, a comment, or
   one of the three names (optional `export `) with a plain value of `[A-Za-z0-9+/=_.:-]`, bare or in one pair of quotes; each name
   exactly once. So no `$( )`, no fourth name, no Windows line ends. Prints only `ok`, or a reason word with line **numbers**, never text.
   It must run before anything sources the file.
8. `KHL_ENV_SHARED`: one read-only script opens the live bot's environment with `bash -ic`, copies its four values to shell variables,
   unsets the four names, sources the checked file, and compares with `[ = ]`. Output per item: `SAME`, `DIFF` or `UNREAD`. Kraken key,
   Kraken secret, master key and URL must all be `DIFF`; `SAME` or `UNREAD` refuses. No value in arguments, files, output or errors
   (`2>/dev/null`, no `set -x`). Without the live values nothing is proven, so `UNREAD` refuses too.
- The existing presence check runs for the copy under `env -i HOME=/root PATH="$PATH" bash -c ...`.
- Launcher, only for a row with `signal_copy_of`: first lines
  `[ "$1" = clean ] || exec env -i HOME=/root PATH="$PATH" LC_ALL=C.UTF-8 bash "$0" clean` and
  `echo 500 > /proc/self/oom_score_adj || exit 1` (out of memory: Linux kills the copy first, as for the Strike bots,
  `tools/strike_deploy.py:395`), then `cd`, source, and the usual `env ... python` line behind `nice -n 10` (the live bot's decision gets the CPU first;
  cost: on a one-CPU host the HL signal can be up to one computation later, far inside its 15 min). `extra_env` stays last, so it wins.
9. `venv_rebuild_ok` is false for the copy: a venv that does not fit refuses, it is never rebuilt.
10. `s_cron` and `s_alerts` for the copy use the guard of `leader_feed_deploy.crontab_replace_sh`: a failed `crontab -l` other than
    "no crontab for" exits 3 and writes nothing.
11. `--step wire_check` (optional step, copy only, needs `--yes-deploy`): on the host, in the clean environment, the venv python POSTs `{}` to
    `<URL>/api/broadcast-close` with the key, 10 s limit, no redirects, and prints `WIRE_STATUS=<code>` only. 422 = right service and key
    (FE:379-385 checks the key first, FE:523-529 refuses the body before any write). 401, 503, 3xx, 404, a timeout: `KHL_WIRE`, step fails.
    Because rule 8 proves the key is not the Kraken key, 422 also proves it is not the Kraken follower. It leaves one harmless
    "payload rejected" line in the HL close log.
- Tests first: one per code; a file with a fourth name, `$(id)`, CRLF, a double name, mode 644, a link; a marker secret in file and live
  env never appears in any output, also on failure; the launcher run in real bash with a hostile parent environment
  (`KRAKEN_MASTER_EXECUTE=1`, Kraken URL, `ROCKET_K1_AUTO_HALT=1`) starts a stub that sees none of it; a failing `crontab -l` leaves
  the crontab untouched; `--host binance-droplet --mode live` sends no script that names the copy; wire codes 200, 302, 401, 422, 503, timeout.

### 4.2 First install, placeholder, compare script
Files: new `tools/kraken_hl_signal_placeholder.py`, new `tools/kraken_hl_compare.py`, TD, `docs/deploy/T1_RUNBOOK.md` (new section 6f, text in section 6
below), `tests/test_hl_signal_deploy.py`, `tests/test_deploy_rehearsal.py`, `tests/deploy_probe_remote.py` (`BOT_DIRS`: the copy uses the
`kraken` fixtures).
- Placeholder: standard library, runs on the old python, prints "not installed: this file never trades or broadcasts" and exits 3. It must not hold the
  text `T1_STARTUP` (TD:990 and 1061 grep for it) and must not import a project file.
12. `KHL_STATE_PRESENT`: on the first install (no `kraken-hl-signal.pre_t1`) preflight refuses when any of these exists in the folder: a tpsl, streak,
    book, pending-close or outbox file, `leader_follow_kraken-t1-ada.json`, `kraken_hold_relay.json`, `kraken_hold_ids.json` (both places),
    `trade_journal.jsonl`, `t1_events_kraken.jsonl`. Copied state could re-send or suppress a live bot's CLOSE. The tool deletes nothing.
- **4.2b compare script:** reads two local `t1_events_kraken.jsonl` files, no network. (a) For each `decision_hour` where both have a `T1_DECISION` with
  `feature_sha256`: equal `feature_sha256`, `action`, `stop`, `target`, `overlay_blocked`. (b) The live bot's decision delay (`ts_utc` minus the hour) before and after
  `--installed <UTC>`: median and maximum. (c) Hours missing on either side. Exit 0 only with at least 12 compared hours, no difference, no
  missing hour after the install, and a median and maximum at most 5 s worse. Too little data (either bot in a trade) = not a pass: keep running.
- Tests first: full rehearsal with the placeholder (shadow-t1 with `--start-stopped`, then live) is OK; an empty folder fails at preflight; a T1 file
  without a rollback point fails at backup, before upload; each state file refuses; a failure at each step after the restart ends halted in shadow-t1 and
  never sends a script with `kraken-bot` or `/root/kraken_rocket/`; a mid-trade restart of the copy passes with a broadcast book and refuses
  with an unbroadcast one; compare: equal, one different sha, 6 s slower, 11 hours, gate-blocked hours ignored.

### 4.3 Two-instance test (test only)
Files: new `tests/test_kraken_two_instances.py`, new `tests/two_instance_driver.py`.
- Each instance is its own **subprocess** of the driver (own folder, own env, the real `kraken.py` with the fakes of `tests/test_kraken_close.py`), one
  shared read-only mirror, two local HTTP servers. In one process the shared modules would hide or fake a leak.
  An audit hook (`sys.addaudithook`: open for writing, rename, mkdir, remove) reports every written path.
- Cases: every write is inside the instance's own folder; trade ids differ; each server hears only its own bot. In A: `HALT_NEW_ENTRIES`,
  `LEADER_FOLLOW_OFF`, corrupt leader state, unreadable outbox; B's posts and book are the same as without it.
  `ROCKET_DISABLE_BROADCAST=1`: gate, decision, book and leader exit run, zero POSTs, `broadcast` stays false. Observe with a Binance trade open: a POST happens
  (pins the fact). Kraken account with a naked position and a venue that refuses every order and cancel: no accepted order, critical alarms, and the entry
  POST still happens. First start while Binance holds ADA: no entry until that trade is over. `LEADER_FOLLOW_OFF` sends entries ungated, and shadow-t1 with
  relay enforce posts an offer (pin corrections 13 and 14). A case that fails because of a "not edited" file: stop and report.

### 4.4a Wire fixture (masters half)
Files: new `tests/test_hl_sender_wire.py`, new `tests/fixtures/hl_sender_wire.json`.
- Payloads caught at `requests.post` from the **real** sender code with a frozen clock and fixed ids: ADA entry BUY and SELL (`broadcast_signal`), CLOSE
  `time_exit` and `leader_exit`, hold `entry` and `reoffer`, BNB CLOSE. Each: path, body, `now_ms`, header **names** only. No URL, no key.
- The test rebuilds them and compares with the file; a difference fails, so the sender cannot change its wire format unseen. It also pins the
  file's sha256 (line ends normalised).

## 5. Task 4.4b, HL repo: contract test (one Sonnet builder, after 4.4a)
Files: new `tests/test_sender_contract.py`, `tests/fixtures/hl_sender_wire.json` (byte copy, same sha256 pin). A needed product change is a finding for the lead.
- Harness as in `tests/test_hold_endpoint.py:32-73` (TestClient, SQLite file, `_now_ms` from the fixture).
- Entry: 200, one signal with the master id, one delivery per user with access; repeat: `duplicate`, no new delivery. CLOSE: 200, one job for a matching open row
  and none for another trade; repeat: `duplicate`. Hold: 200 and delivered to a listed user; same `offer_ms`: duplicate; re-offer: same signal;
  second id for the same Binance hold: 409; hold off: 200 `HOLD_DISABLED`.
- Every route: wrong or missing key 401, unset key 503, nothing written. `{}` to `broadcast-close`: 422 with the right key, 401 with a wrong one, nothing
  written (what `wire_check` relies on). `now_ms` moved 49 h: the CLOSE answers 422.
- The lead adds the module to `TESTS` in the HL `tools/run_gates.py`.

## 6. Runbook text to add (T1_RUNBOOK section 6f), for steps 5, 6, 7, 9
Every step needs the owner's own yes. Each config change is a commit (the tool refuses an unclean tree, TD:4545). Never two deploy tools at once on a host.
`T` = `python tools/t1_deploy.py --host binance-droplet --bot kraken-hl-signal --yes-followers-accept-leader-exit`
First every time: `T --mode <mode> --show-scripts` (dry run). H = `root@128.199.112.15`.

**Step 5, install in shadow (24 h).** By hand, because the tool cannot: create the key, the folder, the env file and the placeholder.
1. Owner, on Kraken's page: a new Futures key with **read only**, no trading, no withdrawal. Check it on the page; nothing else proves it.
2. Owner, logged in on the Kraken host, values typed at a hidden prompt:
   `umask 077; mkdir -p /root/kraken_rocket_hl; cd /root/kraken_rocket_hl; : > .env_hl_signal`
   `for v in KRAKEN_API_KEY KRAKEN_API_SECRET MASTER_API_KEY; do read -rsp "$v: " x; echo; printf '%s=%s\n' "$v" "$x" >> .env_hl_signal; done; unset x`
   `MASTER_API_KEY` is the HL follower's new key (after step 2 of the go-live list), never the Kraken one. Do not copy anything from `/root/kraken_rocket`.
3. `pscp -batch -agent tools/kraken_hl_signal_placeholder.py H:/root/kraken_rocket_hl/kraken_hl_signal.py`
4. Note `free -m; nproc`. Commit `start_verified: true` for the copy. Then
   `T --yes-deploy --mode shadow-t1 --start-stopped`. Not between HH:55 and HH:05. Good = `RESULT: OK` (up to 65 min: it waits for a decision).
5. During the day: `plink -batch -agent H "free -m; df -m /root; ps -o pid,rss,ni,etime,args -C python"`. Stop below 600 MB available.
6. After 24 h copy both `logs/t1_events_kraken.jsonl` to the PC, then
   `python tools/kraken_hl_compare.py --live <file> --copy <file> --installed <UTC>`. Exit 0 = go on.
To stop it (steps 5 and 6 only): `plink -batch -agent H "screen -S kraken-hl-signal -X quit"`. If alerts are installed, expect "BOT NOT RUNNING" mails.

**Step 6, live with sending off.** `T --yes-deploy --mode live --yes-go-live`. The config still has `ROCKET_DISABLE_BROADCAST=1`. Good: `RESULT: OK`, and the event log
shows `T1_ENTRY_BROADCAST` with `ok` false and `_DisabledBroadcaster`. Then `T --yes-deploy --step alerts`.

**Step 7, sending on.** All HL agents off. The copy's book must be empty; if not, the tool refuses: wait, never edit the book.
1. `T --yes-deploy --step wire_check` must print `WIRE_STATUS=422`.
2. Commit the config without `ROCKET_DISABLE_BROADCAST`. `T --yes-deploy --mode live --yes-go-live`.
3. Wait for a real trade (can take days): `T1_ENTRY_BROADCAST` `ok` true, status 200; the same `master_trade_id` in HL `signals`; later `CLOSE_FINAL` done and
   one row in `master_closes`. The tool cannot produce this trade.

**Step 9, BNB hold.** Not 23:55-00:30 UTC. ADA book empty; else add `--owner-allows-open-trade-restart <trade_id>`.
1. Commit `LEADER_HOLD_RELAY: observe`; `T --yes-deploy --mode live --yes-go-live`; read the `HOLD_RELAY_WOULD_*` lines.
2. HL Railway: `HOLD_ENABLED=1`, `HOLD_USER_ALLOWLIST` = the owner. Without offers nothing happens.
3. While `/root/leader_feed/mirror/hold_bnb.json` shows no OPEN trade: commit `enforce`; the same command. If one is open, the owner joins at the next 00:00 UTC.

**While followers hold a trade:** never stop the copy; `touch /root/kraken_rocket_hl/HALT_NEW_ENTRIES` stops entries and offers, closes go on.
Never use `LEADER_FOLLOW_OFF` as a stop: entries then go out **without** the Binance gate and leader exits stop. `--rollback` is refused.
A halt on kraken-master does not halt the copy: halt both. After a binance1 or BNB-hold config re-sign deploy **both** Kraken rows.
A `kraken-master` deploy refused for memory or venv: halt and stop the copy when its followers are flat, deploy, start it again (`--start-stopped`).

## 7. Tools, gate, locks (question 7)

- `t1_twin_deploy.py`, `leader_feed_deploy.py`, `strike_deploy.py`, `alarm_mailer.py`: no change, no new alarm code. Lock hashes: none changes;
  `tools/strategy_lock.py --check` must print both PASS lines.
- `tools/run_gates.py` (lead only): add `test_hl_signal_deploy`, `test_kraken_two_instances`, `test_hl_sender_wire` to **both** `TWIN_REQUIRED` and
  `REQUIRED` in the same place; a self-test compares them. The gate names a forgotten module only for `test_t1_*`, `test_twin_*` and `test_si_*`: these three would
  run unlisted without a word.
- `SHARED_FILES`: do **not** add the wire fixture; the gate would then demand it in the Kraken repo too. The sha pin in both tests does the job.
- `capture_deploy_fixtures.py --check`: no port changes, so 0 files differ; still run it (TD changed, GO_LIVE_CHECKLIST gate 3).
- Failure drill: add rows from 170 to `docs/progress/2026-10-12-deploy-failure-drill.md` (lead): ssh drop at each step of a first install, a failed crontab read,
  wrong key, Kraken URL or key, copied state, deploy without `--bot`, memory full, the copy running during a live-bot deploy.

## 8. Checks

1. Builder: own test files plus `test_t1_deploy`, `test_leader_deploy_tools`, `test_alarm_deploy`, `test_strike_deploy`, `test_leader_feed_deploy`; hidden, once.
2. Lead: diff touches no file on the "not edited" list; the two sha proofs of 4.1a are green; rehearsal, capture check, drill tests and the full gate on the
   worker, once at the end; HL gate once.
3. Two Opus reviews. Money safety: "find a way the copy sends to Kraken customers, or touches the live bot". Operations: run section 6 as a dry run, word by word.

## 9. Not verified

- (Settled by the lead, Railway read 2026-12-23) The HL follower is `hyperliquid-nike-rocket-api-production.up.railway.app` (also
  `rocket-hla.nikepig.com`). `hyperliquid-rocket-api-production...`, the old default in `hyperliquid-vault.py:1278`, is the HL **vault
  dashboard**; the Kraken follower is `nike-rocket-api-production...` / `rocket-kk.nikepig.com`. Both must refuse under `KHL_URL`.
- Whether a read-only Kraken Futures key reads balance, orders and positions; whether request limits are counted per key or per account. Step 5 shows both.
- CPU count, free memory and disk of the Kraken host; what `/root/.bashrc` exports before its interactive guard (the clean environment makes it irrelevant).
- Whether the running live bot is on this commit's pins (if not, the copy's venv step refuses). The old-test line numbers in 4.1a: read, not run.

**Owner questions:** none. The owner acts at the read-only key and env file (step 5), and gives a yes at each step.
