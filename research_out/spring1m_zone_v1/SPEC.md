# SPRING1M_ZONE_V1 — sealed 2026-11-21 (Protocol v3, k = 2, α = 0.025, side +)

**Question.** Inside an active range zone (v2, liquid-500), does a recent spring with a 1m signature beat other zone days of the
same cell, and is it stronger right after SPY reclaims its EMA89?

**Origin.** AMD / CAR / MXL 2026 case studies; descriptive 2004-12: SPRING1M +0.40 (7/9), × SPY reclaim +1.96 (8/9, 213 days).
2004-12 seen → VERIFY 2013-21 decides, HOLDOUT 2022-26 must agree in sign.

**Definitions (frozen, spring_zone.py @ ab3069ec).**
- Zone v2: 20-bar box ≤ 3.5 ATR, active until a close beyond the box ± 0.5 ATR.
- SPRING: undercut of the prior-20 low, reclaimed within 3 sessions, in the last 10 sessions.
- SPRING1M: the undercut day had a negative first hour and closed above VWAP.
- SPY reclaim: SPY crossed above its EMA89 within the last 5 sessions.

**Cells.** year × $-vol quintile × ATR quintile × position decile × **60-day beta quintile**.

| | arm | base | bar |
|---|---|---|---|
| H1 | SPRING1M zone days | zone days without SPRING, same cell | ≥ +0.19 |
| H2 | same, SPY-reclaim days only | same, SPY-reclaim days only | ≥ +0.19 and ≥ 60 % of episodes > 0 |

**First test.** VERIFY H1 < +0.10 → STOP.

**SUPPORTED.** Bar, block bound > 0, ≥ 6/9 years, ≥ 100 tickers, HOLDOUT > 0, H1 ≥ 200 days / H2 ≥ 100 days.

**Controls.** Spring outside zones; spring without 1m; reclaim day only; bands; medians.
