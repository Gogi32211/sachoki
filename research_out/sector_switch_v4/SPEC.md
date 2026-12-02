# SECTOR_SWITCH_V4 — pre-registered 2026-12-03

**Question.** Hold SPY, but switch to cash when almost no sector is healthy. Does that keep SPY's growth and dodge the crashes?

- **Breadth:** how many of the 11 sector indices (the V3 construction) close above their EMA50.
- **Main rule:** OFF (cash) when breadth ≤ 2, else ON (SPY). Decided at a close, applied from the next close (one-day delay). 5 bp per switch; cash earns 0.
- **Yardstick:** VOLTGT = SPY × min(1, 16 % / 20-day realized vol), the house benchmark for managed SPY.
- **Verdict:** BETTER if Sharpe beats both SPY and VOLTGT in both 2004-12 and 2013-21; MIXED if in one window; WORSE if in neither.
- **Grid (descriptive):** OFF at breadth ≤ 0 / 2 / 4 / 5; EMA50 vs EMA100. Also SWITCH × VOLTGT.
