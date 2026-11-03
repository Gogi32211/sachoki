# LL_EARLY_ENTRY_V1 — sealed 2026-11-03 (Protocol v2.1) — mirror of HL_EARLY_ENTRY_V1

**Origin:** LL_TO_HL (2021-26): LLs ending in heavy red capitulation bars are followed by a HL more often (+8-10 pp out of
sample); quiet Z7 slides almost never. Enter the LL itself, without pivot confirmation.

- **PATTERN at t:** ≥ 2 of bars t-2..t are Z1G/Z2G with L46/L5, and bar t is not Z7.
- **CANDIDATE_LL at t:** low[t] ≤ the lows of t-3..t-1 AND low[t] ≤ the last CONFIRMED pivot low (p + 3 ≤ t).

| Test | Events | Side |
|---|---|---|
| H1 | PATTERN & CANDIDATE_LL, Book21 entry next open | + |
| H2 | PATTERN anywhere | + |
| H3 | H1 A2 − mean A2 of CANDIDATE_LL bars without the pattern (same month × band) | + |

k = 3, α = 0.05/3. First test: MINE mean < +0.25 → STOP. verdict_v2 side +. MINE 2004-12, VERIFY 2013-21, HOLDOUT 2022-26
descriptive. Descriptive: how many H1 events became LL → HL, candidate-LL alone, bands, median/win.
