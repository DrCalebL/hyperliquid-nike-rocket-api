# 2026-12-25 Overdue invoice and suspension on the HL dashboard

Branch `claude/hl-overdue-wording` (from `main` aad53d0). NOT live: pushing to `main` deploys, needs the owner's yes.

- `/api/agent-status` has `start_blocked` (None, 'unpaid', 'suspended'), read only, from `User.start_block()`: same as Kraken.
- `paintAgentStatus` says it in banner, badge and details. Start/Stop never change. The words differ from Kraken on purpose: "until it is
  paid" only where paying is the one thing missing (not while entries are closed, the key is expired or expiring, or the agent is off).
- Review (Opus, one round): a customer who pressed Stop has to press Start after paying. Fixed here. Kraken's banner still has the old
  sentence ("paused until it is paid").
- Known limit: an admin suspension with an overdue invoice shows as 'unpaid' first. No code sets that state, only a hand edit.
- Gate on a helper (Linux, CPython 3.13.18): GATES PASS n_tests=2909, 0 failures. No entry SQL changed.
