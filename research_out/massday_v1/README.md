# MASSDAY_V1 — WATCH

## Verdict

**WATCH.** The deciding gate is the confidence interval.

| Item | Detail |
|---|---|
| Hypothesis | A day with an unusually high Edge-fire count (≥ p90 of the previous 250 sessions) is a market-timing signal. |
| Source | BRAIN_ACCOUNT_WATERFALL_V1: 43 % of trades fall on 10 % of days. |
| Seal | `e3b32a0e5026fe9d`, committed in `13085fe` before any outcome. |
| Sample | 119 mass days in 26 episodes, 2021-11 → 2026-07. |
| Comparisons | 1,131 window days; 96 big-down days that were not mass days. |
| Tests | k = 3, one-sided, α = 0.05/3; episodes and 20-day blocks are bootstrapped. |
| Gate | ✗ No test clears its lower bound. All three point estimates are ≥ +1 pp. The rule is: point meets the bar, CI crosses 0 → WATCH. |
| Weakness | **Only 26 independent episodes.** The mass-day mean (1.83 %) is just below the placebo p99 (1.86 %). 2023 is negative for T1. |

## Tests

| Test | Mass days | Comparison | Diff | Lower bound | 95 % CI | Without best episode | Years 22/23/24/25/26 | PASS |
|---|---|---|---|---|---|---|---|---|
| **T1** IWM 20d vs all days | 1.83 % | 0.82 % | **+1.01** | −1.13 | [−0.99, +3.05] | +0.65 | +1.1 / **−1.9** / +2.9 / +1.0 / +3.1 | ✗ |
| **T2** IWM 20d vs big-down days that are not mass days | 1.83 % | 0.73 % | **+1.10** | −1.82 | [−1.61, +3.70] | +0.74 | +1.3 / −0.3 / +2.1 / +2.3 / +0.8 | ✗ |
| **T3** the day's fire basket (raw Book return) vs non-mass days | 2.96 % | 0.66 % | **+2.30** | −1.56 | [−1.25, +5.59] | +1.62 | +2.1 / +5.3 / +1.1 / +0.6 / +6.2 | ✗ |

The best episode, by its own mean, is #18, starting 2025-03-31 (the April 2025 tariff low).

## Descriptive

**Forward returns by horizon (%)**

| | IWM 5d | IWM 10d | IWM 20d | IWM 60d | SPY 20d | SPY 60d |
|---|---|---|---|---|---|---|
| Mass days | 0.16 | 0.70 | 1.83 | **5.37** | 1.73 | 5.16 |
| All days | 0.17 | 0.38 | 0.82 | 2.30 | 1.01 | 3.14 |
| Big-down, not mass | 0.12 | 0.57 | 0.73 | 2.59 | 0.75 | 3.29 |

**Other observations**
- **Little overlap with selloffs.** Only 19 of the 119 mass days are also SPY big-down days. Mass-fire days are not simply selloff days.
- **By regime, IWM 20d after mass days:**
  - SPY above its EMA200: +1.48 (n 65), against all days +0.72;
  - SPY below its EMA200: +2.24 (n 54), against all days +1.08.
- **No clean dose-response.** IWM 20d by trailing fire-count percentile decile, 0 → 9: 1.48, 0.50, 0.09, 0.28, 0.09, 0.26, 0.31, 2.10, 0.97, 1.89. Both ends of the distribution are high, and the effect does not climb steadily with the fire count.
- **Episodes are split.** 15 of 26 have a positive IWM 20d mean. Big winners: 2024-08-02, 2025-03-31, 2024-05-29, 2026-03-02. Big losers: 2025-02-03, 2025-02-28, 2023-09-21.

## Reading

- The direction is consistent and the size is economically interesting: about +1 pp on the index and +2.3 pp on the basket over 20 sessions. Other horizons agree, with 60d at roughly +3 pp on the index.
- With 26 episodes, the interval cannot separate this from luck.
- The decile curve is U-shaped, not monotone, and that weakens the story.

This is a **WATCH**: no build, and nothing goes into the Brain.

Five years of data give 26 episodes, about 5-6 a year. A forward read would need several years before it could decide anything.
