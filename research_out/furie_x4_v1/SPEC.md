# FURIE_X4_V1 — sealed 2026-11-04 (Protocol v2.1)

**Question.** Two 〰 FURIE ×4 states picked on the AMD descriptive case (`research_out/furie_amd_case/RESULT_4scales.md`):
do they hold on the 20-year universe?

**Features** (`features.py`, no outcomes): for every bar the six Churchill & Brown formulas are fitted to the trailing
12 / 32 / 64 / 128 closes exactly as `backend/furie.describe` (parity asserted); kept per scale the end slope of the BIC-best
curve and the last bar's σ. `dir` = 4 arrows, `hi` / `lo` = scales with z ≥ +2 / ≤ −2.

**Hypotheses (k = 2, α = 0.05/2 one-sided)**
| | arm | side |
|---|---|---|
| H1 | ⇈3+ — bar ≥ +2σ above its curve on ≥ 3 of 4 scales, 20-bar cooldown | booster + |
| H2 | ↑↑↓↓ — 12 & 32 curves rising, 64 & 128 falling, 20-bar cooldown | veto − |

**Base.** A2 (date × price band × ATR-quintile opportunity set). **Trend control** TA = A2 − mean A2 of the same date's
eligible bars with the same 128-bar arrow (arm rows excluded) — on AMD the 32×128 "pullback" was nothing but the 128 trend.

**First test.** side × MINE A2 < +0.25 or side × MINE TA < 0 → STOP.

**Bar.** verdict_v2 (≥ +0.5, block bound, MINE & VERIFY sign, ≥ 12/18 years, max year share ≤ 0.25, ≥ 200 days,
≥ 100 tickers; WEAK ≥ +0.3 & day bound) **and** side × TA ≥ +0.25 with MINE and VERIFY TA on the claimed side;
otherwise TREND_ONLY. AMD excluded. HOLDOUT 2022-26 descriptive.
