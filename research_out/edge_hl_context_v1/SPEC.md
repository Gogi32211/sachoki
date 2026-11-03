# EDGE_HL_CONTEXT_V1 — sealed 2026-11-03 (Protocol v2.1)

**Origin:** EDGE_PIVOT_OVERLAP (hindsight): several reversal setups do better when their fire lands on an HL than on an LL.
Real-time version: CONTEXT = type of the most recent CONFIRMED pivot low (p + 3 ≤ t): HL (trend alive) or LL.

**Estimand:** x = A2 − the same setup's mean A2 in the same calendar year (within-setup), averaged per ticker-day.
Fires: 20-year edge_hist_v1 + v2 (2004 – 2021-09), Book21-eligible.

| Test | Events | Side |
|---|---|---|
| H1 | ticker-days with HL context | + (booster) |
| H2 | ticker-days with LL context | − (veto) |

k = 2, α = 0.05/2. First test: H1 MINE < +0.25 → STOP; H2 MINE > −0.25 → STOP. verdict_v2 on the claimed side.
MINE 2004-12, VERIFY 2013-21. No holdout in this frame. Descriptive: per-setup context shares and A2, bands.
