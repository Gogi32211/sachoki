# V4_HIST20_V1 — RESULT: 0/3 NULL (first-test STOP on all three)

Seal `190b7baf990ed9ff`, spec commit f5195d2e. Protocol v3; measure M = h20 market-excess (same day, liquid-500, rows not in the arm).

## Verdict per hypothesis

| test | MINE 2004-12 | VERIFY 2013-21 | pooled M | block bound | years | HOLDOUT 22-26 (descr.) | verdict |
|---|---|---|---|---|---|---|---|
| H1 V4 ≥ 60 (+) | +0.004 | +0.061 | +0.033 | −0.13 | 10/18 | day-mean +0.12 | NULL (STOP) |
| H2 V4 ≥ 90 (+) | +0.002 | +0.064 | +0.033 | −0.11 | 11/18 | +0.18 | NULL (STOP) |
| H3 V4 < 0 (−) | **+0.176** | +0.035 | **+0.112** (wrong side) | — | 9/18 | −0.26 | NULL (STOP) |

## Descriptive
- **Bands (pooled M):**

  | band | <0 | 0-10 | 10-25 | 25-45 | 45-60 | 60-90 | 90-120 | ≥120 | >45 (app green) |
  |---|---|---|---|---|---|---|---|---|---|
  | M | +0.11 | +0.10 | +0.01 | +0.01 | −0.02 | −0.03 | +0.02 | +0.02 | +0.03 |

  There is no staircase. HOLDOUT 2022-26 does have one, from −0.26 to +0.23: that is the era the weights were set on.
- **Rank IC (daily):** MINE +0.0007, VERIFY +0.005, HOLDOUT +0.011.
- **Placebo, 20 weight permutations:**
  - H1: real +0.033, placebo mean +0.001, p95 +0.056; 25 % of the placebos beat the real score.
  - H2: 20 % of the placebos beat it.
  - H3: the real V4 < 0 does better than every placebo, which is the wrong side for a veto.
- **Edge content:**
  - H1 ∧ Edge chip +0.09, H1 without an Edge chip −0.05, Edge alone +0.07.
  - The small positive in V4 is its Edge keys.
- **Price band:**
  - In the arm, <$21 is +0.51 and ≥$89 is −0.15.
  - H3 <$21 is +0.76, so this is a price-band effect, not V4.
- **Robustness checks:**
  - Book60 M: H1 +0.29 / H2 +0.26 / H3 −0.18. This is not the sealed horizon, and A2 for h20 ≈ 0 (H1 −0.02), so it is volatility, not V4.
  - All liquid rows: H1 +0.09, H2 +0.07, H3 −0.05.
  - Top-20 tickers removed: H1 +0.007.
  - Dropping the ▽△ and turn-echo keys changes nothing (H1 +0.04).
- **Data:**
  - V4 join: hist 100 %, prod 96.8 %.
  - Score rebuilt from keys × weights: parity 100 %.
  - H1 HOLDOUT event mean is NaN because a few base days are empty, so the day-mean is reported instead.

## Reading
On the 18 years it never saw, V4 does not separate stocks at 20 days. That holds for every threshold, every band and the rank IC; the result is indistinguishable from random weights. The negative zone (V4 < 0) is, if anything, slightly better than average (bearish signals = oversold). V4 only "works" in 2022-26, where its weights were chosen, which is the in-sample signature. Nothing changes in V4, the Brain or the chart.
