# CLUSTER_CAP_V1 — NULL (first-test STOP)

Seal 25b2f14a99bcd6bf. The run.py fix (`DataFrame.eq` clash) went in before any outcome was read.

**First test, MINE 2004-12, seeds 1-5.** The cap binds hard: it skips a median 39 % of the fills that were attempted. Yet the median ΔmaxDD is **−1.1 pp, worse**, so the test STOPs.

| seed | BASE maxDD / Sharpe / CAGR | CAP | random-skip PLACEBO |
|---|---|---|---|
| 1 | −59.2 / 0.22 / +2.4 | −62.8 / 0.22 / +2.5 | −55.7 / 0.38 / +6.1 |
| 2 | −61.2 / 0.17 / +1.3 | −62.3 / 0.22 / +2.5 | −65.5 / 0.34 / +5.3 |
| 3 | −56.1 / 0.26 / +3.4 | −56.8 / 0.24 / +2.8 | −55.8 / 0.38 / +6.4 |
| 4 | −50.7 / 0.46 / +8.1 | −62.8 / 0.32 / +4.7 | −64.0 / 0.10 / −0.2 |
| 5 | −57.0 / 0.19 / +1.9 | −56.3 / 0.14 / +0.9 | −64.4 / 0.17 / +1.4 |

Medians vs BASE:

| arm | ΔmaxDD | ΔSharpe | ΔCAGR |
|---|---|---|---|
| CAP | −1.1 | −0.02 | −0.6 |
| PLACEBO | −4.3 | +0.12 | +3.0 |

**Reading.**
- The account drawdown over 2004-12 (≈ −50…−62 %, 2008) is market beta. Holding fewer correlated names in the same cluster does not remove it, which agrees with PORTFOLIO_RISK_V1.
- Seed-to-seed spread is huge (BASE CAGR +1.3…+8.1, maxDD −51…−61). Which candidate fills a slot is close to a lottery (RANK_POOL_V1).
- Nothing changes in the Brain.
