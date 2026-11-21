# SPIKE_DOWN_SUB50_V1 — sealed 2026-11-21 (Protocol v3, k = 2, α = 0.025, side +)

**Question.** On a down day (close < previous close) with close < SMA50, does a 1m volume spike that day lead to a better
market-excess return than the same condition without a spike?

**Origin.** Post-hoc in M1_SPIKE_MAP_V1 supp (2022-26 only): A20 +0.14 with spike vs −0.47 without (Δ +0.60). Hence
2022-26 = HOLDOUT, descriptive only; MINE 2004-12 and VERIFY 2013-21 decide.

**Spike** (features.py, frozen): a regular-session minute with volume ≥ 20 × that minute-slot's prior-20-session mean,
≥ 1,000 sh, ≥ $50k, on a liquid day (prior-20 1m $-volume ≥ $5M, prior close ≥ $2), and ≥ 20 × the slot's prior dollar mean
(split-seam guard). Covered day = 1m bars present, ≥ 10 prior sessions, liquid. Parity vs the 2022-26 scan: AMD 36/36,
PLTR 54/54, KO 218/218.

**Contrast.** SPK − NOS in cells year × $-volume quintile × ATR quintile × daily-RVOL quintile (so the spike must add
over plain liquidity and over a high-volume down day).

| Test | Outcome | First test (MINE) |
|---|---|---|
| H1 | Book60 M (market-excess) | STOP if < +0.10 |
| H2 | 20-day hold, same-day demeaned | STOP if < +0.10 |

**SUPPORTED** = pooled ≥ +0.19, block bound > 0 at α, MINE and VERIFY > 0, ≥ 12/18 years > 0, ≥ 200 days, ≥ 100 tickers.
**WEAK** = ≥ +0.095 and day bound > 0. Else NULL.

Descriptive: HOLDOUT, unmatched and $-volume-only contrasts, share-rule spike, size tiers, the other three day/trend cells,
price bands, top-20 removed, medians, 1m coverage.
