# 2026-12-23 account, billing and access fixes: pages (package B)

Spec: `docs/superpowers/specs/2026-12-23-account-billing-consensus.md`. Branch `claude/hl-acct-b`; backend (package A) is separate and
both go out in one deploy.

- The service key is no longer read by `/dashboard` or written into the page (closes script injection through `?key=`).
  `static/key_intake.js` takes it from `?key=` or `#key=` in the browser, stores it and clears the address.
- No page puts the key in an address: requests and CSV downloads send `X-API-Key`; login and setup store the key instead.
- The admin waive route calls `BillingServiceV2.waive_invoice` (package A). `/` lists no endpoints; `/test-email` needs the admin password.
- `static/key_intake.js`, `tests/test_dashboard_key.py`, `tests/test_key_not_in_urls.py` and `login.html` are meant to be byte-identical
  in the Kraken repo.
- A key link to a different account than the saved one asks first; setup shows whose account it is (`/api/users/verify`) before
  sending the wallet key; logout reloads the page; blocked storage hands the key over after `#`.
- Not tried in a real browser. After a deploy: an old `?key=` link logs in and the address clears; both CSV buttons; Start/Stop.
