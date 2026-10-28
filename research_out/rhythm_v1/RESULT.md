# RHYTHM_V1 · D1 result (2026-10-29) — STOP on all three TFs → programme CLOSED (spec SPEC.md, sealed 7098c44)

| TF | stocks | raw ρ real / null | ρ_partial real [95 % CI] | ρ_partial null | Δρ [95 % CI] | probe Δρ (+ac1, VR5) | τ median real / null | verdict |
|---|---|---|---|---|---|---|---|---|
| 1D (E2↔E3) | 2,546 | 0.43 / 0.14 | 0.056 [0.021, 0.094] | 0.057 | −0.001 [−0.042, 0.043] | −0.045 | 8.66 / 9.01 | STOP |
| 1H (E2↔E3) | 2,058 | 0.58 / 0.17 | 0.145 [0.102, 0.185] | 0.082 | +0.063 [0.013, 0.113] | +0.028 | 7.95 / 8.79 | STOP (ρ < 0.20) |
| 1W (E1↔E2) | 3,002 | 0.27 / 0.03 | 0.039 [0.005, 0.074] | 0.018 | +0.021 [−0.018, 0.061] | +0.010 | 8.77 / 8.98 | STOP |

What the raw stability was (real ρ after one covariate at a time):
| TF | none | tie share | ATR% + log $vol | all three |
|---|---|---|---|---|
| 1D | 0.43 | 0.08 | 0.24 | 0.06 |
| 1H | 0.58 | 0.21 | 0.49 | 0.15 |
| 1W | 0.27 | 0.05 | 0.13 | 0.04 |
rank-corr(tie share, τ): 1D −0.81 · 1H −0.95 · 1W −0.58.

Reading
- A stock's "rhythm" (pivot time scale τ) looks stable across eras only because of the TIE SHARE: bars with an equal low / high
  (tick size vs price, cheap / illiquid names) create adjacent pivots and shorten τ. That is a price-grid property, not a cycle.
- After ATR%, liquidity and ties, τ carries no more era-to-era information than shuffled bars (1D Δρ −0.00, 1W +0.02).
- 1H keeps a small residual (+0.06) that halves once trendiness (lag-1 autocorr, VR5) is regressed out (+0.03, CI spans 0):
  intraday mean reversion, i.e. Hurst, not a rhythm.
- Every stock's τ sits close to the universal random-walk value (IQR real 1D 8.1-9.0 vs null 8.8-9.2 bars; real is a little
  SHORTER = ties + mean reversion). No stock has its own clock to stretch with one coefficient.
- M (hazard by bars-since-pivot / τ) and the groups / phase step are NOT run (sealed rule: 1D and 1W must both CONTINUE).
- The distance columns stay in the pivot files as description (bars_prev_*, swing_*_pct).
