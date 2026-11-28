# SYSTEM_V1 — sealed 2026-11-28 (k = 2)

**Account.** The REGIME_EXPO_V1 engine with Book exit, 10 slots and 50 paired runs. The system has three layers:

| layer | rule |
|---|---|
| exposure | slots = 10 × clip(16 % / SPY 20-day volatility, 0.3, 1) |
| buys | E1 earnings reaction (AR ≥ 2.95 ATR) takes priority, then 🧊Coil-Floor only when SPY > EMA200 |
| exit | Book exit |

**Tests.**
- **H1** SYS vs the current Edge account (BASE): Sharpe better in ≥ 40/50 runs and median maxDD better by ≥ 5 pp, in both MINE 2004-12 and VERIFY 2013-21.
- **H2** SYS vs SPY buy-and-hold: median Sharpe ≥ SPY's in both windows.
- **First test:** MINE Sharpe better in < 25/50 runs → STOP.

**Descriptive arms.**
- Remove each layer in turn: no vol-target, no E1, no Coil-Floor, Coil-Floor without the regime filter.
- Placebo: random candidates matched per day.
- HOLDOUT 2022-26.

**Honesty.**
- Vol-target and the Coil-Floor regime split were seen on 2004-21.
- E1 is out of sample only in 2004-12.
- The combination itself is new.
