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
