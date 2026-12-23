# Hyperliquid unified accounts, 2026-12-23: built, OFF, not deployed

Branch `claude/hl-unified`, on top of the account/billing work. Spec:
`docs/superpowers/specs/2026-12-23-hl-unified-accounts-consensus.md`.

- Step 1 closes a hole by itself and may ship alone: a mode typed into `HL_ACCOUNT_MODES_ACCEPTED` that the code
  cannot read (`portfolioMargin`, `dexAbstraction`, anything new) accepts nobody.
- With the variable unset, `disabled` or `disabled,default`, every Hyperliquid call, weight and result is unchanged
  (guards in `tests/test_unified_accounts.py`).
- Left: full gate, two reviews (money safety; off = as now), the owner's testnet checks (spec section 8; runbook
  `docs/runbooks/HL_HOLD.md`, "Unified accounts").
- Unproven: `tokenToAvailableAfterMaintenance` is undocumented; the perp state's positions are relied on (C3, C6).
- Review fixes: an empty spot reply is believed only beside an empty perp state (twice in the hourly check); no
  deposit/withdrawal row while USDC is on hold; the mode is read on any drop over $10 seen as perp; misspelled env modes
  are alarmed (`HL_MODE_ENV_IGNORED`). Testnet tools run from `C:\Users\loopy\venvs\hl-testnet` (runbook).
- Wallet-change race (all accounts, unified or not): the entry re-reads key and wallet under the in-flight token
  (`SQL_CREDS`, new in the pinned set); setup answers 409 to a new wallet while the token is held.
