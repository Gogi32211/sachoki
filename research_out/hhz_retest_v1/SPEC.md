# HHZ_RETEST_V1 — sealed 2026-11-12 (k = 3, α = 0.0167 one-sided)

**Question.** Buy the *held retest* of a broken HH zone. Does it beat the same-day market on Book60? Is it better when the zone was
entered ≥ 3 times before it broke? Is waiting for the retest better than buying the breakout?

**Definitions (features.py, causal).**
- Pivot high is 3-bar and usable from bar p+3. HH = a pivot above the previous pivot.
- Zone = [HH − 0.5·ATR, HH]. Visits: the pivot is visit 1, and a new visit = high ≥ bottom after ≥ 3 bars below.
- Breakout = first close > HH; k = visit number.
- Retest: within 20 bars price departs (low > HH + 0.25·ATR), then comes back (low ≤ HH + 0.25·ATR). Held = close > HH, buy next open.

**Tests.**
- H1 retest k≥3: M > 0.
- H2 retest k≥3 − retest k=1.
- H3 retest (all) − breakout (all).

**First test.** MINE value < +0.10 → STOP, per hypothesis.

**Bar (Protocol v3).** H1 = verdict_v3 on 2004-21, plus both MINE and VERIFY > 0. H2/H3: difference ≥ +0.19, joint block bound > 0, both windows > 0, ≥ 200 days and ≥ 100 tickers per arm. WEAK = ≥ +0.095 with a day bound > 0.

**Power (before the seal).** MDE 80 %: H1 0.82, H2 0.88, H3 0.22 (optimistic). H1/H2 detect only large effects.

**Seen before.** The ZONE_RETEST mirror (−0.89; the 2nd touch on the up side −6.18) and TRIANGLE_V1 0/3.

**Descriptive.** k ladder (P(break | visit k), P(held retest | break), failed breaks), price bands, eras, top-20 removed, Fama-MacBeth with 9 factors, k = 2, HOLDOUT 2022-26.

**Action.** Nothing changes live. The Pine script `pine/261112_HHZ_RETEST.pine` is display only.
