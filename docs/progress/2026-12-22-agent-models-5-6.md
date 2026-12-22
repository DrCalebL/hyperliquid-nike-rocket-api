# Agent models 5.6 in the shared workflow block (2026-12-22)

Owner rule 2026-12-22 (global ~/.claude/CLAUDE.md): agent roles run Opus 5.6 and Sonnet 5.6; Haiku stays 5.5; no role above
Opus `medium`; no Fable. The FULL-WORKFLOW block in root CLAUDE.md now names Opus/Sonnet 5.6 (`claude-opus-5-6`,
`claude-sonnet-5-6`) and says the effort step never goes above `medium`. The block stays byte-identical in all four rocket repos
(massive-rocket-algos, kraken-nike-rocket-api, hyperliquid-nike-rocket-api, hyperliquid-vault-rocket-api). Docs only: no code,
port, lock or deploy change, so no gate run.
