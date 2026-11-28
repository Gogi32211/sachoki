# VOLTGT_SPY_V1 — sealed 2026-11-29 (k = 2, α = 0.025)

**Rule.** Hold SPY at a weight of min(1, 16 % / 20-day realised vol), decided on the previous close. The rest sits in cash at 0 %. Turnover costs 2 bp.

**Tests.**
- **H1:** Sharpe ≥ SPY total return + 0.05 in MINE 2004-12 and in VERIFY 2013-21, and the block-bootstrap lower bound of the 2004-21 difference is > 0.
- **H2:** max drawdown is ≥ 10 pp smaller than SPY held at the same average constant weight, in both windows.
- **First test:** STOP if the MINE Sharpe difference is < +0.05.

**Descriptive.** Target 12 % / 20 %, 60-day vol, monthly rebalance, an EMA200 rule. HOLDOUT 2022-26.

**Honesty.**
- A known, contested published effect.
- The SPY path is seen; this is a baseline study.
- Cash at 0 % works against the rule.
