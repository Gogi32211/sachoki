# REGIME_SPLIT_V1 — do the P/D sequence codes add anything INSIDE a regime? (2026-10-14)

**Question (user).** "Shouldn't we separate signal behaviour in bull and bear trends — otherwise we always get a statistical average of 0?" Spec sealed `036b43bd6a0fa7c0`, k = 18 (6 codes × 2 regimes increments + 6 interactions), α = 0.05/36, VERIFY read once. Regime = the stock's own EMA50 > EMA200 at t (UP, 63 % of VERIFY bars) else DOWN; strata = regime × pos20 × body × ATR% × year, so every increment is measured against same-regime, same-location, same-candle bars. Outcome r20/ATR (signed); P(+2ATR first) lift and xbook descriptive.

## Result: 1 / 18
| code | regime | nV | r20 increment [CI] | years 22-26 | P(UP) lift | xbook pp |
|---|---|---|---|---|---|---|
| PU | UP | 70,100 | **+0.136 [+0.05, +0.23] PASS** (MINE −0.14 — sign flipped) | +.24 +.11 +.18 +.03 +.20 | 1.017 | +0.58 |
| PU | DOWN | 32,427 | +0.032 [−0.09, +0.17] | | 1.012 | −1.37 |
| PUP | UP / DOWN | 30k / 16k | +0.12 / +0.06, CIs cross 0 | | 1.02 / 1.02 | +0.69 / −1.41 |
| PUU | UP | 23,605 | +0.118 [−0.03, +0.22] | | 1.010 | +0.32 |
| PUU | DOWN | 0 | — (an ordered stack IS the UP regime) | | | |
| DU | UP / DOWN | 101k / 48k | −0.005 / +0.063 | | 0.995 / 0.995 | +0.43 / −1.62 |
| DUU | UP / DOWN | 47k / 20k | −0.025 / −0.008 | | 0.98 / 0.99 | +0.40 / −1.73 |
| DUP | UP / DOWN | 21k / 13k | −0.019 / −0.063 | | 0.99 / 1.02 | +0.51 / −1.39 |
| interactions UP−DOWN | all six | | CIs all cross 0 (PU +0.10 [−0.03, +0.28]) | | | |

Regime alone (all VERIFY bars): r20/ATR UP +0.268 vs DOWN +0.130; P(UP first) 0.461 vs 0.441; **xbook UP +0.28 pp vs DOWN −1.51 pp** (cross-like green bars: +0.36 / −1.53).

## Reading
- **The "average of zero" is not +X and −X cancelling. It is ≈ 0 in both regimes.** The six increments are the same size (and sign) inside UP and inside DOWN; no interaction contrast leaves zero.
- **What differs by regime is the regime.** Every code's xbook is +0.3…+0.7 pp in UP and −1.4…−1.7 pp in DOWN — bull and bear codes alike — and the all-bars baseline is +0.28 / −1.51. The codes simply inherit the stock's regime (the sub-200 suppressor / 🏆 RS gate fact); they do not add to it.
- PU-in-UP passes the registered rule but its MINE increment was −0.14 (sign flip) — +0.14 ATR in 20 bars, not robust, not a trade.
- PUU has no DOWN fires by definition, so "PUU works in bull regimes" is the regime wearing a label.
- SPY-regime split (descriptive, SPY-DOWN only 0.7–3.7k fires in 2024-26): every code negative under SPY-DOWN (−0.13…−0.29) — again the regime.

## Verdict
Splitting by regime is the right instinct and the right control — but as a **stratum**, not as a hunting ground: once the regime is in the baseline, the P/D sequence codes add nothing in either direction, in either regime. The regime itself is the information, and it is already in the book (RS gate, sub-200 suppressor, Wyckoff MARKUP/MKDN). Nothing built.
