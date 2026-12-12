# TL_RETEST_V1 — 0/2 NULL (seal 5cf69e641dca6dd7, both first tests STOP)

**After a descending ╲ trendline break, buying the retest is the same trade as buying the break, and nothing visible between
the break and the retest tells a good retest from a bad one.**

Data: 46,489 up breaks of the app's STRUCT v2 ╲ line on liquid-500 days, 2004-01 … 2026-09, 2,291 tickers.
- RETEST 53 %, FAIL 23 %, NONE 24 %. The shares are the same in every window.
- A retest comes 3 bars after the break (median); 75 % come within 4 bars.
- Outcome: Book exit, M2 = market excess, which decides. Raw % is shown.

## Entries — same events, 2004-21 (descriptive except E1 vs E2 = H1)
| entry | n | raw mean | raw median | win % | vs market |
|---|---|---|---|---|---|
| E1 break bar → next open | 36,851 | +1.53 | +1.05 | 53.5 | **+0.23** |
| E2 retest bar → next open | 19,433 | +1.53 | +1.11 | 53.3 | **+0.22** |
| E3 close above the retest high (≤ 5 b) | 11,335 | +1.39 | +1.02 | 53.2 | +0.15 |
| E4 close above the break-bar high | 12,909 | +1.48 | +1.16 | 53.7 | +0.27 |
| E2L resting limit at the line (incl. fills that fail) | 27,834 | +1.56 | +1.08 | 53.3 | (+0.46, open-of-fill-day clock) |

## Sealed tests (α = 0.025 one-sided)
| test | MINE 2004-12 | VERIFY 2013-21 | HOLDOUT 2022-26 | pooled 2004-21 | years | verdict |
|---|---|---|---|---|---|---|
| H1 E2 − E1 (retest − break) | **−0.09** (first test < +0.25 → STOP) | +0.10 (block −0.21) | −0.36 | −0.02 (block −0.23) | 8/18 | **NULL** |
| H2 best MINE path combo (R \| PARA-prep on the retest bar) | +1.74, but placebo p95 is +2.20 (median +1.68) → STOP | **−0.12** (block −1.19) | +1.19 (block −0.87) | +0.76 (block −0.02) | 13/18 | **NULL** |

## Why (descriptive, hindsight lenses)
- **Buying the break, split by what happened next:**
  - breaks that ran away without a retest (NONE): +4.45 vs market;
  - breaks that retested: −0.41;
  - breaks that failed: −2.79.
  - Waiting for a retest avoids the failures, but it also misses the runaways. The two cancel. The paired "E2 − E1 on breaks that
    retested" (+0.64) only looks good because it conditions on the future.
- **Good vs bad retests** (top vs bottom third of M2, 6,478 each, raw +15.7 % vs −10.8 %) look identical at the retest close:

  | feature | good | bad |
  |---|---|---|
  | break volume | 0.99× | 1.02× |
  | break close position | 0.82 | 0.82 |
  | pullback bars | 2 | 3 |
  | pullback volume vs break bar | 0.87 | 0.86 |
  | retest volume | 0.89× | 0.89× |
  | retest RSI | 56.7 | 56.7 |
  | RS intact | 57 % | 58 % |
  | SPY up | 86 % | 82 % |

  The largest mark ratios are small and rare:
  - ZRT (zone-retest Edge) on the break bar: 7.8 % vs 5.1 %;
  - ▽△ rev on the retest bar: 28 % vs 22 %;
  - v2 BUY on the retest bar: 9.7 % vs 15.1 %, i.e. less common in the good ones.
- **Era tilt (E2 vs market):**

  | era | vs market |
  |---|---|
  | 2004-07 | +0.12 |
  | 2008-12 | −0.39 (against) |
  | 2013-17 | +0.48 |
  | 2018-21 | +0.80 |
  | HOLDOUT 2022-26 | +0.49, but raw median −1.95 % |

- **Examples:** examples_good.png and examples_bad.png, 6 + 6 from HOLDOUT, chosen at random by seed. At the entry dot the two sets look alike.

## Notes
- The line is the app's `tl_lines` rule (parity 40/40). Its slope is ATR/14 per bar, so every ╲ is a descending line by construction.
- 2,446 conditions were searched on MINE. The best single (PARA-prep, +1.74) sits below what reshuffled outcomes give (p95 +2.20),
  so it is the maximum of noise. On VERIFY it is −0.12.
- This adds to the closed family: trendline cross (07-2026, med −0.93), SHELF_BREAK_V1 0/3, SPRING_BO_RETEST_V1 0/2,
  BASE_RETEST_HIST_V1 (box retest − break +0.32 WEAK), TRIANGLE_V1 0/3, STRUCT_MTF_V1 0/2, CHAIN_BREAK_V1 WEAK.
