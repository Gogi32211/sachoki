# PIVOT_LTF_V2 — swing-level breaks (new HH / LL) on 15m: fake vs real, and money (sealed, stage 2 of PIVOT_LTF_V1)

## Data contract
- **Breaks:** 210,458 (3-3 pivots stamped on p + 3) on liquid-500 days, 2004-26. 197,808 have 15m bars.
  - Same feature code as FAKE_BREAK_LTF_V2.
- **Labels and money** are computed in test.py only. Stage 1 looked at MINE 2004-12 only.
- **Caveat:** many swing breaks coincide with the ▭ box exits of FAKE_BREAK_LTF_V2, whose VERIFY result is known (classification replicated, money NULL). This VERIFY is therefore not fully independent.

## Tests (k = 3, α = 0.0167)
- **H1:** late-push score Q5 − Q1 fake ≥ +3 pp on VERIFY (first test). Money Δ1 = SM(Q1) − SM(Q5).
- **H2:** next-session first-hour top − bottom tercile fake ≤ −5 pp (first test). Money Δ2 = CONFIRMED S1030 (10:30 entry).
- **H3:** LL breaks only — the long excess of late-push Q5 minus Q1-Q4 (a fake LL / spring as a long).
- **SUPPORTED:** Δ ≥ +0.19, block bound > 0 at α, ≥ 6/9 years, ≥ 200 days.
- **WEAK:** Δ ≥ +0.095 and day bound > 0.

## Cells (frozen from MINE)
Direction × dist [0.12, 0.25, 0.43, 0.72] × depth [1.7, 2.31] × arrival back_bars [3, 5].
