# WICK_SEQ3_V1 — 0/2 STOP (seal fdb37b25b82a082c)

| arm | MINE A2 | VERIFY A2 | HOLDOUT A2 | MINE+VERIFY | MINE PC | VERIFY PC | years | block bound | verdict |
|---|---|---|---|---|---|---|---|---|---|
| H1 WP↑→WP↓→WP↑ (+) | +0.09 | +0.03 | +0.06 | +0.06 | +0.13 | +0.06 | 12/18 | −0.11 | STOP |
| H2 WP↓→WP↑→WP↓ (−) | +0.08 | +0.09 | +0.04 | +0.09 | +0.08 | +0.09 | 6/18 (wrong side) | +0.25 | STOP |

PC = A2 − same-date mean of single WP↑ (H1) / WP↓ (H2) bars that are not the sequence. 20-bar cooldown; 46k events each, ~6.9k tickers.
Sequences: 156k each on the full frame (0.6 % of bars); single WP↑ / WP↓ 2.3 M each.

- Both directions land at the same +0.06..+0.09: the alternating-wick churn, not its direction — and the mirror (claimed veto)
  is on the wrong side. Both far below the +0.25 first-test bar.
- Descriptive: inside contexts the sequence does not help: rev MINE +0.29 / PC −0.05, VERIFY +0.08 / PC +0.17, HOLDOUT −0.18 / −0.57;
  flat −0.07 / −0.25 / −0.50; retest −0.49 / −0.32 / −0.62 (PC −0.09 / −0.60 / −0.42 — worse than a single WP↑ at a retest).
- up5 ≥ 3 (three or more WP↑ in 5 bars) −0.22 / −0.16; ↑↓↑ then WC↑ next bar −0.10 / −0.08 (HOLDOUT +0.41, one era).

## By year and by SPY regime (post-hoc, descriptive — by_year.py / by_year.out / RESULT_by_year.json)
User: signals are time-varying, read per year. Day-mean A2 per year with a day-cluster 95 % CI; SPY regime = SPY close vs EMA200.

| arm | + years | years CI ≠ 0 | lag-1 r of yearly means | same sign next year | 2004-07 | 2008-14 | 2015-21 | 2022-26 | SPY bull | SPY bear |
|---|---|---|---|---|---|---|---|---|---|---|
| ↑↓↑ | 10/23 | 0 | −0.13 | 0.55 | +0.35 | −0.12 | −0.29 | −0.14 | −0.01 | −0.55 [−1.11,+0.01] |
| ↓↑↓ | 9/23 | 2 (−) | +0.16 | 0.55 | +0.07 | +0.11 | −0.43 | −0.12 | −0.11 | −0.14 |
| single WP↑ | 10/23 | 1 | −0.10 | 0.41 | +0.04 | +0.02 | −0.00 | −0.07 | +0.01 | −0.02 |
| ↑↓↑ & rev | 11/23 | 2 (−) | −0.35 | 0.36 | +0.27 | +0.12 | −0.42 | −0.03 | −0.05 | −0.12 |
| ↑↓↑ & retest | 7/23 | 1 (−) | −0.28 | 0.50 | +0.02 | −0.54 | −0.42 | −0.35 | −0.16 | −1.71 [−3.17,−0.24] |

Years do swing (±0.5..1 pp), but the swing does not persist: last year's sign predicts next year's at a coin flip (0.36-0.55) and
the yearly means are uncorrelated or anti-correlated — variability without a regime that could be followed. The only stretch on
the booster side is ↑↓↑ in 2004-07 (+0.35, CIs all cross 0). In SPY-bear regimes ↑↓↑ is worse, not better (−0.55; at a retest −1.71).
