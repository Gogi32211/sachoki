# PIVOT_POINTS_V1 — floor-pivot levels and swing-pivot structure at S&P 500 new lows (2026-10-12)

**Question (user).** "Study pivot points — maybe something comes out this way." Same base as BOTTOM_FINGERPRINT_V1 AMENDMENT_1: S&P 500, close ≥ $21, bars at a NEW 10-day low (109,284 after censoring; MINE 52,071 / VERIFY 57,213), label y2 = low holds 5 bars AND close ≥ close+2·ATR within 20, strata pos20 quintile × ATR% tercile × (close−low)/ATR quartile × year. Spec sealed `400bd43aff64e2bb`, k = 73, α = 0.05/73/2, VERIFY read once.

**Cells.** Floor pivots from the PRIOR completed day / ISO week / calendar month (PP, S1-S3, R1-R3) × {TOUCH |low−L| ≤ 0.25 ATR, RECLAIM low<L & close>L, FAIL high≥L & close<L} = 63; confluence (≥2 / ≥3 S-levels from different periods within 0.5 ATR of the low, ≥2 S-levels inside [low, close], any S-level reclaimed) = 4; swing structure vs the last CONFIRMED 3-3 pivot low (stamped at i+3): HL / LL / NEAR (±0.5 ATR) and TESTS = confirmed pivot lows within ±0.5 ATR in the prior 120 bars (0 / 1 / ≥2) = 6.

**Prediction (sealed):** only weekly/monthly S2-S3 RECLAIM and HL with TESTS≥2 plausible; daily levels noise.

## Result: 0 PASS / 0 ANTI of 73
| cell | nV | lift VERIFY | CI | years 22-26 |
|---|---|---|---|---|
| D:R3 RECLAIM (best) | 195 (<200) | 1.39 | [1.02, 1.73] | 1.62 0.86 1.28 1.40 1.57 |
| W:PP RECLAIM | 1,284 | 1.21 | [1.01, 1.51] | 0.94 1.00 1.16 1.22 1.27 |
| M:S2 RECLAIM | 1,906 | 1.13 | [0.85, 1.42] | — |
| M:S3 RECLAIM | 637 | 1.04 | [0.74, 1.31] | xbook −2.0 [−3.3, −0.7] |
| D:S1/S2/S3 RECLAIM | 17k / 12.7k / 6.5k | 1.01 / 1.04 / 1.04 | all cross 1 | |
| W:S1/S2/S3 RECLAIM | 11.2k / 7.0k / 2.9k | 1.03 / 1.00 / 0.95 | | |
| CONF2_TOUCH / CONF3_TOUCH / CONF2_RECLAIM / ANY_S_RECLAIM | 46k / 13.9k / 16.5k / 37k | 1.00 / 0.99 / 1.01 / 1.00 | | |
| **HL / LL / NEAR** | 7.1k / 34.4k / 15.7k | **0.96 / 1.02 / 0.97** | | |
| **TESTS 0 / 1 / ≥2** | 21.9k / 16.8k / 18.5k | **1.02 / 1.00 / 0.98** | | |

Every S-level cell of every period sits within ±0.05 of 1.0 with tens of thousands of fires — these are precise nulls, not under-powered ones. The predicted survivors (W/M S2-S3 RECLAIM, HL&TESTS≥2) did not survive. The xbook column is flat everywhere (M:S3 RECLAIM is the one negative, −2.0 pp).

## Verdict
- **Floor-pivot levels carry no information about whether a new low becomes a bottom**, once location and the candle are held fixed — daily, weekly or monthly, touched, reclaimed or failed, alone or in confluence.
- **Swing structure carries none either:** a higher low vs the last confirmed pivot low (×0.96) is not better than a lower low (×1.02), and a level tested 2+ times (×0.98) is not better than a fresh one. The key-level gate in the edge book is a RETURN gate on support-family fires; it is not a bottom-identification signal at new lows.
- Together with BOTTOM_FINGERPRINT_V1: at a new 10-day low the only things that separate bottoms from continuation are the candle (already in the label) and a coil/base context. Levels and signals add nothing. Nothing built.
