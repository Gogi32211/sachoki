# BLEND_V1 — sealed 2026-11-28 (k = 2)

**Question.** SPY core + SYSTEM_V1 satellite, rebalanced at month end with a 5 bp cost. Two mixes:

| hypothesis | SPY | satellite |
|---|---|---|
| H1 | 70 % | 30 % |
| H2 | 50 % | 50 % |

**Rule.** Each mix must meet both conditions in MINE 2004-12 and in VERIFY 2013-21:
- Sharpe > SPY in ≥ 40/50 SYSTEM_V1 paths;
- median max drawdown at least 5 pp smaller than SPY scaled to the same volatility.

**First test.** STOP if B70 beats SPY's Sharpe in < 25/50 paths in MINE.

**Controls.** The same blends with the current Edge account and with the random-candidate placebo as the satellite. HOLDOUT 2022-26 is descriptive.

**Not yet computed.** The SYS vs SPY correlation; it is computed only in the run.
