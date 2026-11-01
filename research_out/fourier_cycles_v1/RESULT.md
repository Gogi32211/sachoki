# FOURIER_CYCLES_V1 — RESULT (run 2026-11-01, spec 735ae8d)

**STOP at T0.** Neither buy signal beats its own ticker-shift placebo in MINE:
- STRONG_UP d_MINE −0.35 (placebo mean −0.05, p95 +0.19), n 23,406
- SYNC_UP d_MINE −0.04 (placebo mean +0.23, p95 +0.36), n 50,745
Main tests NOT JUDGED (tables below are non-confirmatory).

Outcome = A2 minus same-day same-RSI-bucket mean (pp), MINE / VERIFY / HOLDOUT, MV mean, years with claimed sign, 3x3 plateau on VERIFY:

| test | MINE | VERIFY | HOLDOUT | MV | years | plateau | raw A2 MV | median | win |
|---|---|---|---|---|---|---|---|---|---|
| H1 STRONG_UP buy | −0.35 | −0.80 | −0.54 | −0.59 | 5/18 | 0/9 (all 9 cells −0.65..−0.85) | −0.62 | −2.66 | 39 % |
| H2 SYNC_UP buy | −0.04 | −0.49 | −0.12 | −0.28 | 6/18 | 0/9 (all −) | −0.32 | −2.05 | 42 % |
| H4 SYNC_UP in RS+ | +0.25 | −1.01 | +1.16 | −0.15 | 8/18 | 0/9 | −0.33 | −1.68 | 41 % |
| H5 STRONG_DOWN avoid | +0.24 | +0.36 | +0.37 | +0.31 | 3/18 | 0/9 (all 9 cells +0.36..+0.44) | +0.34 | −0.99 | 46 % |

**Post-hoc reading (not a claim):** the indicator works BACKWARDS. A C2+C3 trough sync is followed by under-performance,
a crest sync by out-performance, in every window, every price band and every one of the 9 parameter cells. The band-pass
phase is a normalised MACD (EMA 0.6p − EMA 1.5p): "trough" = falling momentum, which continues. STRONG_UP as an avoid flag
and STRONG_DOWN as a momentum buy are forward-seal candidates only.

**Slutsky check (300 tickers, real vs return-permuted synthetic, same filter):**

| | real | synthetic |
|---|---|---|
| SYNC_UP per 1000 bars | 13.5 | 12.0 |
| STRONG_UP per 1000 bars | 7.8 | 7.3 |
| median spacing of C2 troughs (bars) | 13.5 | 17.5 |
| C2 phase autocorr lag 27 | 0.62 | 0.62 |
| C2 phase autocorr lag 55 | 0.41 | 0.39 |

The "cycles" are the filter's: a series with no memory at all produces the same waves at the same rate. The C2 phase is
not even periodic at 55 bars (autocorr at the half-period would be negative for a real 55-bar cycle; it is +0.62).
