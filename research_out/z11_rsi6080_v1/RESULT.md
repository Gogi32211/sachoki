# Z11_RSI6080_V1 — RESULT · 0/3 (deciding first test STOP)

Sealed bab0f25; one run (z11.py). Coverage is as in T11_RSI6080_V1: MINE/VERIFY 99.5 %, HOLDOUT 69 %.

**First test (MINE): STOP.** E (Z11 @ RSI 60-80) A2 is −0.335 vs the zone's −0.169 → Δ −0.166, while the bar was ≤ −0.5. H1-H3 are therefore NULL by rule. Figures are on MINE ∪ VERIFY, n = 49,536, 4,047 days, 6,526 tickers.

| test (claimed < 0) | mean | MINE / VERIFY / HOLDOUT | block bound (upper) | years < 0 | verdict |
|---|---|---|---|---|---|
| H1 A2 | −0.14 | −0.34 / +0.02 / +0.30 | +0.12 | 11/18 | NULL |
| H2 vs Z10 same zone | −0.10 | −0.03 / −0.15 / +0.19 | +0.15 | 8/18 | NULL |
| H3 A2r (shape) | −0.08 | −0.25 / +0.06 / +0.21 | +0.18 | 11/18 | NULL |

**Mirrored short** (gross of borrow, upper bound):

| | mean | median | win | median > 0 years | excess vs matched shorts |
|---|---|---|---|---|---|
| MINE ∪ VERIFY | −1.76 % | −3.55 % | 39 % | 3/18 | +0.05 |
| HOLDOUT | −1.72 % | −3.82 % | 41 % | 0/5 | −0.52 |

- Forward 5 / 10 / 20-bar excess: −0.10 / −0.15 / −0.06. The bar is followed by a small, short-lived softness, and nothing that pays a short.

**Descriptive.**
- RSI bands (A2, MINE / VERIFY / HOLDOUT):

  | RSI | MINE | VERIFY | HOLDOUT |
  |---|---|---|---|
  | 60-70 | −0.46 | +0.15 | +0.33 |
  | 70-80 | +0.11 | −0.41 | +0.19 |

  The sign flips between windows → no plateau.
- Price bands: $8-21 +0.10 · $21-89 −0.22 · ≥ $89 −0.18.
- Clustering: 93.5 % of events fall on days with ≥ 5 such bars (median 7 per day). These are market-wide gap-up-and-fade days, not stock-specific tops.
- Median A2 is −1.42 vs mean −0.14, which is the right-skew of the long book. The A2 mean is what decides.

**Reading.** At RSI 60-80, Z11 is an HH pivot ×1.5-1.7 (TZ_RSI_ZONES_V1), but buying it is not reliably worse than the matched set or than Z10. Shorting it loses −1.8 % per trade, the same as shorting any bar in the zone.
- This is the third sealed confirmation that pivot identification ≠ payoff (Z2G_T5_V1, T11_RSI6080_V1, Z11_RSI6080_V1).
- The short side stays CLOSED.
