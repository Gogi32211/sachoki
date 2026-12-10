# P89_FOLLOW_V1 — "use what works while it works" on the 17 P89 arms (sealed, Protocol v3)

## Data contract
- **Inputs:** the same P89 event table and flags as P89_LADDER_V1 (sha-checked in test.py).
- **Contract:** see p89_ladder_v1/SPEC.md. Lake join 1.0, 0 duplicate keys. The seam guard ±20 / +21 bars is on 1D closes.
- **Knowability of the rule:** the state for month m uses only arm events whose h20 exit close is dated before the first trading day of m.
  - Exact maturity, not a fixed lag.
  - Entry is the next open.
- **Universe:** liquid-500 P89 (seen in P89_LADDER_V1). This study measures a different thing — a monthly on/off procedure, not an arm.
- **Era:** marks built on 2021-26, so HOLDOUT 2022-26 is descriptive only.

## Question
The user's rule: trade an arm only while its own trailing-12-month market-excess result is positive. Does that beat the same arm's
other months? All 17 arms of P89_LADDER_V1 are in; none was selected:
- the ladder;
- 13 co-signals (w3);
- P3 same bar;
- breadth ≥ p90;
- count3 ≥ 7.

## Rule
- **Monthly state:** T = mean M (h20 − same-day liquid-500 mean) of the arm's matured events from the last L = 12 months.
- **ON** if T > 0, **OFF** if T ≤ 0, with ≥ 20 trailing events. Otherwise no state.
- **Δ** = equal-weight mean over arms of mean M(ON) − mean M(OFF).

## Test (k = 1, α = 0.05 one-sided)
- **First test:** MINE 2005-12 Δ < +0.19 → STOP.
- **SUPPORTED:** VERIFY 2013-21 Δ ≥ +0.19, block bound > 0 (stationary bootstrap over days, mean block 20, all arms together), and ≥ 12/17 arms ON > OFF.
- **WEAK:** Δ ≥ +0.095 and day bound > 0.
- Otherwise NULL.

## Controls and descriptive
- **Placebo:** the same state series circularly shifted (≥ 12 months), 1000 times. Reported, not a gate.
- **Plateau:** L = 6 / 24.
- **Breakdowns:** per arm, per year, ON vs always (what a trader gets).
- **Other versions:** the rule on all liquid P89; Book60 (with the stop) under h20-decided states; the PC version; HOLDOUT.

## Amendment 1 (2026-12-10, before any outcome)
- The first seal b5f3ada33d28bad5 (8e2ab3d4) said 18 arms. The arm list (unchanged) has 17.
- test.py's own assertion stopped the run at load, before any outcome was computed. The bar is kept at ≥ 12 arms.
