# COILFLOOR_WHY_DESC — what separates Coil-Floor zones that rose (descriptive, not sealed)

**Design.** The discriminators were fixed before outcomes (commit before run; one SPY-query syntax fix, no outcome seen).

**Universe.** 42,038 L500 Coil-Floor fires, 2004-26.

**Measure.** M20 / M60 = day-mean excess over the same-day L500 mean. A2 = ATR-matched excess.

All Coil-Floor fires: M20 +0.16 / +0.31 / +0.00 · M60 +0.36 / +1.07 / +0.38 (2004-12 / 2013-21 / 2022-26).

## Same sign in all three windows (M20 and A2)

| split | 2004-12 | 2013-21 | 2022-26 | share of fires |
|---|---|---|---|---|
| **zone age 10-29 d** | +0.78 (A2 +1.86) | +2.91 (A2 +3.87) | +0.58 (A2 +2.80) | ~6 % |
| **zone age 30-59 d** | +0.97 | +0.91 | +1.21 (M60 −0.34) | ~7 % |
| zone age ≥ 60 d | +0.07 | +0.12 | −0.07 | ~83 % |
| **SPY > EMA200** | +0.27 | +0.40 | +0.10 | |
| SPY < EMA200 | −0.09 | −0.48 | −0.26 | |
| **RS-vs-SPY held > 60 d** | +0.31 | +0.80 | +0.62 | |
| RS-vs-SPY below | +0.04 | −0.18 | −0.40 | |
| Technology / Consumer Discretionary | +0.75 / +1.15 | +1.64 / +0.61 | +1.48 / +0.30 | |
| Consumer Staples | −0.21 | −0.77 | −0.35 | |

## Not consistent

- **Tightness** (≤15 / 15-25 / 25-35 %): the order flips between windows.
- **Fire order in the zone** (first vs repeated): flips.
- **Volume dry-up**: driest quintile +0.35 / +0.88 / +0.02, heaviest −0.31 / −0.04 / +0.04. Weak and not monotone.
- **Price band**: below $21 strong in 2004-21, flat in 2022-26.

## Notes

- **Zone age** = consecutive days the prior-25-bar range stayed ≤ 35 %.
  - An old zone (≥ 60 d) is mostly a permanently quiet stock. A young zone is a stock that was volatile and has just compressed.
  - The young-zone gain survives the ATR match (A2 above).
- **Multiple testing.** About 30 cells were read, so a few will be consistent by chance. Sector (12 cells) is the weakest of the consistent splits.
- **Every reading here is in-sample.** All 20 years of L500 are now seen. A verdict needs an untouched universe (Coil-Floor fires outside L500 and outside today's S&P) or a forward read.
- **AMD 2026.** Coil-Floor fired on 02-04 / 02-05 at the start of the zone. In March RSI was above 40, so Coil-Floor did not fire.
