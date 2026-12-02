# SECTOR_SWITCH_V4 — WORSE (pre-registered 96d1a165)

SPY, but cash when ≤ 2 of the 11 sector indices are above their EMA50. Applied with a one-day delay, 5 bp per switch.

| account | 2004-12 CAGR / Sharpe / maxDD | 2013-21 | 2022-26 | 2004-26 | 2008 | Covid | 2022 |
|---|---|---|---|---|---|---|---|
| **SWITCH** (main) | +0.6 % / 0.11 / -47 % | +10.8 % / 0.96 / -19 % | -1.7 % / -0.06 / -36 % | +4.1 % / 0.38 / -47 % | -26.1 | -7.6 | -34.0 |
| SWITCH × VOLTGT | +1.2 % / 0.17 / -35 % | +9.4 % / 0.91 / -17 % | -0.7 % / 0.01 / -29 % | +4.1 % / 0.42 / -35 % | -20.1 | -7.6 | -28.5 |
| VOLTGT (SPY × min(1, 16 %/vol20)) | +5.7 % / 0.47 / -36 % | +14.3 % / 1.13 / -18 % | +9.1 % / 0.68 / -20 % | +9.9 % / 0.77 / -36 % | -21.4 | -17.6 | -16.9 |
| SPY (+1.8 % div) | +4.6 % / 0.32 / -55 % | +16.1 % / 0.99 / -34 % | +11.1 % / 0.69 / -24 % | +10.6 % / 0.63 / -55 % | -36.6 | -34.0 | -18.5 |

Grid (descriptive), 2004-26 CAGR / Sharpe · time ON · switches · 2008 / 2022:
- EMA50_off_le0: +7.0 / 0.54 · 91.4 % · 222 · -28.3 / -23.4
- EMA50_off_le2: +4.1 / 0.38 · 81.0 % · 376 · -26.1 / -34.0
- EMA50_off_le4: +5.8 / 0.56 · 72.3 % · 454 · -11.6 / -18.0
- EMA50_off_le5: +5.1 / 0.52 · 67.1 % · 504 · -13.6 / -15.8
- EMA100_off_le0: +8.9 / 0.67 · 93.0 % · 126 · -19.7 / -24.2
- EMA100_off_le2: +4.7 / 0.43 · 84.1 % · 272 · -17.8 / -36.7
- EMA100_off_le4: +6.4 / 0.61 · 75.9 % · 292 · -7.9 / -18.9
- EMA100_off_le5: +6.2 / 0.62 · 70.8 % · 319 · -1.7 / -8.0

## Notes

**The breadth switch whipsaws.**
- The main rule switched 376 times in 22 years.
- It sold near lows and bought back after rebounds: 2022 −34 %, worse than SPY's −18.5 %.
- Only Covid was dodged (−7.6 % vs −34 %).

**No grid cell beats VOLTGT.** The best, EMA100 OFF ≤ 5, gets 2008 −1.7 % and 2022 −8 %, but CAGR is +6.2 % and Sharpe 0.62.

**VOLTGT stays the best managed SPY.** Sharpe 0.77 vs SPY 0.63, CAGR 9.9 % vs 10.6 %, maxDD −36 % vs −55 %, 2008 −21 % vs −37 %.

**Today** (2026-11-30): 5 of 11 sectors are above their EMA50.
