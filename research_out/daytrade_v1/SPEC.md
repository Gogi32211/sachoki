# DAYTRADE_V1 — sealed 2026-12-23 (k = 3, α = 0.05/3 one-sided)
**Question.** Does a same-day rule leave money after spread and slippage? Human version of spec.json (the JSON decides).

| | entry | stop | exit |
|---|---|---|---|
| H1 opening-range breakout | first 1m high above the 09:30-09:34 range (green first 5m bar), next 1m open | 0.10 ATR14 | close |
| H2 VWAP pullback | first hour above VWAP; first 5m touch from 10:30 that closes back above, next 1m open | touch low − 0.10 ATR14 | close |
| H3 SPY/QQQ noise band | price outside the usual 14-day move for that time, and beyond VWAP; checked every 30 min; long and short | back inside band / VWAP at a check | close |

**Universe H1/H2.** 20 highest 09:30-09:34 relative volumes per day; ≥ $5 as traded, ≥ 1 M shares/day.
**Costs per side.** Stock 5 bp, stop fill 10 bp, SPY/QQQ 1 bp; ×2 reported.
**Windows.** MINE 2022-24 (net ≤ 0 → STOP) · VERIFY 2025-01..2026-12-22 decides.
**Controls.** Same day's eligible stocks at random arm-like minutes with the same stop; H3 = same position path on random days.
H1 / H2 controls use every eligible stock that day, not only those that broke out: random entries on breakout days only would know the future.
**SUPPORTED.** Both windows > 0; VERIFY block bound > 0; beats control with bound > 0; > 0 without the best 10 days; ≥ 200 days.

**Data contract.** SPY/QQQ 0 duplicate minutes, all sessions 2022-01-03..2026-12-22. Liquid (≥ 1 M shares, ≥ $5) names that left the market:
175 of 220 present overall, 140 of 153 since 2023 → 2022 is mildly survivor-tilted. One bar per (key, day, minute) and one row per (symbol, day) enforced.
RVOL5, ATR, volume average and σ use prior sessions only; RVOL5 is known at 09:35. Early-close days are not traded.
