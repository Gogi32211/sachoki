# RSI_COIL_MTF_HOLD_V1 — NULL by the sealed bar, but the effect size replicated (+0.29 vs in-sample +0.30)
seal 9a4b665ac71b6bb3 · single HOLDOUT read 2022-01-03..2026-10-28 (purged) · survivor universe (Massive 1m B store)

| | n | days | M | M median | raw | % up |
|---|---|---|---|---|---|---|
| F6: 1H RSI min < 25 during the 1D retest | 20,362 | 1,090 | **+0.56** | −3.06 | +0.94 | 45.0 |
| rest | 41,941 | 1,110 | +0.27 | −3.30 | +0.47 | 44.1 |
| **Δ** | | | **+0.29** | | | |

The joint block bound is −0.11 and the iid-day bound −0.01, so the result is **NULL** at the bar (needs Δ ≥ +0.19 with block bound > 0).

**Descriptive.**
- **Δ by year:** 2022 −0.65 · 2023 +0.31 · 2024 +0.54 · 2025 +0.29 · 2026 +0.96 (4/5 positive; 2022 bear year against).
- **1H-min ladder:** 0-15 −0.56 · 15-20 −0.31 · **20-25 +0.93** · 25-30 +0.31 · 30-35 +0.28 · ≥ 35 +0.13. In 2004-21 the 15-20 bin also paid (+0.34); here only 20-25 does.
- **Δ by ATR quintile:** +0.78 / +0.45 / −0.58 / −0.08 / +1.29.
- **Bands:** Δ positive in all three (< $21 +0.22, $21-89 +0.35, ≥ $89 +0.23).
- **Survivor check:** the 12,009 uncovered signals (delisted names) have M +0.16, raw −1.43; all signals in the window M +0.33.

**Reading.** The point estimate repeats the in-sample size (+0.30 → +0.29) on data nobody had seen, in 4 of 5 years. The design's MDE was ≈ 0.5, as declared before the seal, so this read could not separate +0.3 from 0. Evidence is suggestive, not confirmed. The bar decides: NULL.
