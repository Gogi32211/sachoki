# HL_EARLY_ENTRY_V1 — sealed 2026-11-03 (Protocol v2.1)

**Origin:** HL_TO_HH (2021-26): "heavy Z (L46/L5) → T3/T4" on an HL is followed by a HH ~70 % (base 57 %), stable, but the high
comes ~5 bars after the HL — the 3-bar pivot confirmation eats the move. Test the early entry, without pivot knowledge.

- **PATTERN at t:** bar t-1 = Z with L46/L5, bar t = T3/T4.
- **CANDIDATE_HL at t:** low[t] ≤ the lows of t-3..t-1 AND low[t] > the last CONFIRMED pivot low (p + 3 ≤ t).

| Test | Events | Side |
|---|---|---|
| H1 | PATTERN & CANDIDATE_HL, Book21 entry next open | + |
| H2 | PATTERN anywhere | + |
| H3 | H1 A2 − mean A2 of CANDIDATE_HL bars without the pattern (same month × band) | + |

k = 3, α = 0.05/3. First test: MINE mean < +0.25 → STOP. verdict_v2 side +. MINE 2004-12, VERIFY 2013-21, HOLDOUT 2022-26
descriptive. Descriptive: how many H1 events became HL → HH, candidate-HL alone, bands, median/win.
