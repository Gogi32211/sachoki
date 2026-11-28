# BLEND_V1 — 0/2: H1 NULL · H2 NULL

**Seal:** cfc556d56590878e

**Design.** SPY core + SYSTEM_V1 satellite, rebalanced at month end with a 5 bp cost, over 50 paths. Medians are shown.

## SYS satellite

| | correlation SYS vs SPY | blend Sharpe (SPY) | paths with Sharpe > SPY | maxDD − vol-matched SPY maxDD | CAGR (SPY) |
|---|---|---|---|---|---|
| **B70** MINE 2004-12 | 0.62 | 0.239 (0.224) | 33/50 | +1.6 pp | 2.8 % (2.5) |
| **B70** VERIFY 2013-21 | 0.58 | 0.902 (0.878) | 34/50 | +1.8 pp | 13.4 % (14.0) |
| B70 HOLDOUT 2022-26 | 0.61 | 0.516 (0.618) | 6/50 | +0.4 pp | 7.4 % (9.8) |
| **B50** MINE | 0.62 | 0.244 (0.224) | 32/50 | +4.1 pp | 2.8 % (2.5) |
| **B50** VERIFY | 0.58 | 0.871 (0.878) | 22/50 | +4.0 pp | 12.9 % (14.0) |
| B50 HOLDOUT | 0.61 | 0.409 (0.618) | 5/50 | −2.0 pp | 5.5 % (9.8) |

## Controls (B70; paths with Sharpe > SPY in MINE / VERIFY)

| satellite | correlation | paths with Sharpe > SPY |
|---|---|---|
| current Edge account | 0.87 / 0.81 | 6/50 / 0/50 |
| random-candidate placebo | 0.63 / 0.62 | 15/50 / 6/50 |

## Read

- **The rule needed ≥ 40/50 paths and ≥ 5 pp; neither mix meets it.** The SYS satellite gives SPY-like Sharpe (+0.015..+0.024) with 1.6-4 pp less drawdown at matched volatility, and is worse in 2022-26.
- **SYS is less correlated with SPY than the current account (0.6 vs 0.85).** It blends better than the current account and than random candidates, but not enough to improve on SPY in a measurable way.
- **Nothing changes.**
