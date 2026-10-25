# REGIME_TIMING_V1 (seal 76b23ec876da9464) — 0/3 PASS; SPY-trend is the right direction but untestable (≈ 1 bear episode)

F(d) = Book.adj of RSI<35 bars minus RSI≥65 bars on day d. F mean: MINE **+0.87**, VERIFY **−1.52** (the flip).
T = buy the side the indicator names minus the other side (block bootstrap, 60-day blocks, alpha 0.05/3).

| indicator | MINE T | VERIFY T [lb] | DIP-regime days MINE / VERIFY | F in DIP / MOM (VERIFY) | by year 22 / 23 / 24 / 25 / 26 | verdict |
|---|---|---|---|---|---|---|
| I1 SPY < EMA200 → dip | **+1.60** | **+1.27** [−0.76] | 53 % / 7 % | −1.87 / −1.50 | +2.0 / +1.2 / +1.1 / +2.4 / −0.5 | FAIL (bound) |
| I2 VIXY > SMA50 → dip | −0.32 | +0.71 [−1.18] | 20 % / 27 % | −1.54 / −1.52 | −1.9 / +1.6 / +0.2 / +2.2 / −1.0 | FAIL |
| I3 factor momentum (d-120..d-61) | +1.78 | −0.51 [−2.50] | 62 % / 26 % | −3.95 / −0.68 | +1.7 / +1.8 / −0.5 / −0.5 / −0.4 | FAIL |

Reading:
- I1 passes the size rule in both windows and 4/5 years, but its VERIFY value is almost entirely "it said MOMENTUM on
  93 % of days and momentum won"; on the few VERIFY dip days (2025 sell-off) dip-buying did NOT beat momentum
  (−1.87 vs −1.50). The 2021-26 history holds about ONE bear regime (2022), so "bear → buy dips, bull → buy strength" is
  a single observation — it cannot be validated on our data, only on a longer history or forward.
- I3 (the factor's own recent performance) inverts out of sample — same lesson as LS v1: chasing the factor's recent
  winner is regime overfit.
- I2 (VIX trend) separates nothing.
Nothing changes in the Brain.
