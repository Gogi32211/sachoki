# POS_RISK_SIZE_V1 — NO_CLEAR_DIFFERENCE

Seal f10ef820bc798e18 (spec commit 0fac26f). Engine: REGIME_EXPO_V1 with only the per-position size changed (size ∝ 0.0269 / ATR%, cap 2×). 2,203,508 hist candidates. Paired comparison over 50 runs.

| window | Sharpe better | Sharpe R1 / BASE | maxDD R1 / BASE | Δ maxDD | CAGR R1 / BASE | placebo |
|---|---|---|---|---|---|---|
| MINE 2004-12 | **41/50** | 0.18 / 0.10 | −51.9 / −66.5 | **+15.6** | +1.7 / −0.6 | real +0.09 > p90 +0.03 |
| VERIFY 2013-21 | 17/50 | 0.22 / 0.24 | −38.6 / −47.3 | **+8.7** | +2.2 / +2.8 | real −0.04 < p90 +0.04 |
| 2022-26 prod (descr.) | 20/50 | 0.11 / 0.14 | −25.0 / −30.3 | +4.1 | +0.5 / +0.8 | — |

**Reading.**
- **maxDD is smaller in all three windows.** The placebo (same sizes, random match) does not change maxDD (−0.1 / −0.4 pp), so the protection comes from matching size to volatility, not from holding less.
  - Gross invested is 0.92 vs 0.97.
  - The share of invested value in names under $21 is 0.21 vs 0.22.
- **Sharpe improves only in MINE**, which holds the 2008 crash. In 2013-21 and 2022-26 it is slightly lower: CAGR −0.8 pp/yr in both.
- **By year (R1 − BASE, median return):**
  - Bear years win: 2008 +14.4, 2011 +1.9, 2015 +3.8, 2016 +1.5, 2018 +4.2, 2022 +5.1.
  - V-rebound and momentum years lose: 2019 −5.4, 2020 −8.5, 2023 −3.9, 2026 −5.7.
  - 12/23 years better overall.
- **Crises (median return R1 / BASE):**
  - GFC −38 / −46, with maxDD −47 / −63;
  - 2008 −34 / −48;
  - COVID −28 / −27;
  - full-year 2020 −12 / −4.
- **What it is:** insurance. It cuts losses in slow bears and pays for it in sharp recoveries, the same trade-off as the account-level vol-target (REGIME_EXPO_V1 R2).
