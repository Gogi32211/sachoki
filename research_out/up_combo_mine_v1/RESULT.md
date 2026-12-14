# UP_COMBO_MINE_V1 — 0/10: no combination of signals on one bar lifts the probability of a rise by 3 points out of sample

Seal `56a02541546dd8cd`. 2,788,545 liquid-500 bars 2004-26, 1,527 signals (arrow atoms excluded), outcome = first ±2 ATR close from close[t] in 20 bars.
Base P(up): 54.1 % (2004-12), 55.3 % (2013-21), 52.7 % (2022-26). Mined on 2004-12 only: 590 single signals with a positive t → 80 → 2,959 combinations → 251 passed the
MINE filters (≥ +3 pp, both halves positive) → ten frozen → read once on 2013-21. Effect = arm minus rest after day and cell effects, in probability points.

| # | combination (frozen on 2004-12) | 2004-12 (mined) | 2013-21 (95 % CI) | raw P(up) arm / rest 2013-21 | 2022-26 | money 2013-21, pp | verdict |
|---|---|---|---|---|---|---|---|
| C01 | S3U phase ∧ far above EMA50 ∧ L5 = PS | +3.4 | −0.3 (−2.3 … +1.5) | 54.1 / 55.4 | +2.9 | +0.22 | NULL |
| C02 | RSI-2 low ∧ H0 ∧ C0 (one-sided 20-bar trend, far from pivot levels) | +3.3 | **+1.3 (+0.0 … +2.5)** | 57.6 / 55.3 | +1.6 | +0.10 | NULL |
| C03 | RS held 61+ days ∧ TR phase B RA/D? ∧ C0 | +5.1 | +1.0 (−1.8 … +3.7) | 56.0 / 55.3 | +1.7 | +0.44 | NULL |
| C04 | RSI-2 low ∧ TR phase A ∧ H0 | +3.6 | +0.4 (−0.8 … +1.6) | 56.3 / 55.3 | +1.9 | −0.43 | NULL |
| C05 | RS intact ∧ RSI-2 low ∧ far above EMA50 | +5.5 | +1.2 (−0.6 … +3.0) | 55.9 / 55.3 | **+3.5** | +0.32 | NULL |
| C06 | 5-day return in the 2nd-lowest fifth ∧ S3U ∧ far above EMA50 | +4.0 | +0.7 (−1.1 … +2.4) | 55.3 / 55.3 | +2.7 | +0.43 | NULL |
| C07 | OVD cd30 ∧ H0 ∧ C0 | +3.2 | **+1.4 (+0.1 … +2.6)** | 57.3 / 55.3 | +1.3 | +0.18 | NULL |
| C08 | 1H reversal today ∧ TR phase A ∧ H0 | +3.1 | −0.2 (−1.3 … +0.9) | 55.3 / 55.3 | +1.5 | −0.34 | NULL |
| C09 | OVD cd60 ∧ TR phase A ∧ H0 | +3.6 | +0.6 (−0.7 … +1.8) | 56.1 / 55.3 | +2.2 | −0.11 | NULL |
| C10 | far above EMA200 ∧ C0 ∧ L5 = PS | +3.7 | +0.8 (−1.2 … +2.7) | 55.1 / 55.3 | +2.8 | +0.24 | NULL |

- **Shrinkage.** What the search found as +3.1 … +5.5 pp is −0.3 … +1.4 pp on the next nine years: about a fifth survives. None reaches the +3 bar; none even reaches WEAK (+1.5 with the block bound above 0).
- **A small tilt is probably real.** 8 of 10 are positive in 2013-21 and all 10 in 2022-26 (+1.3 … +3.5); the two best (C02, C07: RSI-2 low, or OVD cd30 = late-day buying inside a 5-day decline, while the price has stayed on one side of its EMA20 for 20 bars (H0) and is far from confirmed pivot levels (C0)) have 95 % CIs just above 0 and
  raw P(up) 57.3-57.6 % vs 55.3 %. But the placebo pipeline's one frozen combination read +1.6 pp on 2013-21 — a +1 pp reading is inside what the procedure produces from nothing.
- **Money:** −0.4 … +0.4 pp vs the rest, every CI spans 0.
- **Placebo** (labels moved between tickers, 87 % coverage): 760 "positive" singles, only 2 combinations passed the MINE filters (251 in the real run), 0 SUPPORTED → the control held; verdicts are reliable.
- **What the best single signals on 2004-12 were** (no 2013-21 read): L5 = VR-PS-R2L +2.0, SHAPE legs 🏆 +3.0, UV3 ≥ 30 +1.8, RSI < 30 +2.3, far above EMA200 +1.2, RS held 61+ days +1.2 — oversold-in-strength and
  relative strength, not candle codes. No T/Z code, no L code and no TZ W / M code entered the ten.
- Resolved-label share: 76-79 % in every arm (no selection through unresolved rows). No combination contains a fitted-family member that changes the reading.

Conclusion: on one bar, with every 20-year signal we own, the probability of a rise can be moved by about one point, not by three. The direction of the next 2-ATR move is not in the bar's signals. No live rule changed.

Correction (same day): H0 / C0 were first described here as a "quiet, compressed phase" — wrong. By `backend/studio/bar_physics.py`: H0 = low entropy of "which side of the EMA20" over 20 bars (a persistent one-sided trend), C0 = Coulomb field below half its own median (price far from confirmed pivots).
