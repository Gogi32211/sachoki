# OTT_V1 — sealed spec (Protocol v3)

**User:** 2026-11-15, pasted the Pine "Optimized Trend Tracker" with chart settings → "ki, gavtestot orive" → plan → "ki, daluqe".

**OTT** = the user's Pine v4 script ported line by line (features.py): close, **WWMA 7**, **1.4 %**, ratcheting stops, OTT drawn 2 bars back.

| | event / rule | side | first test (MINE 2004-12) |
|---|---|---|---|
| H1 | Support-line BUY: crossover(MAvg, OTT[2]) — entry | + | STOP if M < +0.19 |
| H2 | OTT colour-change BUY: crossover(OTT[2], OTT[3]) — entry | + | STOP if M < +0.19 |
| H3 | exit on the 30 lake setups' trades: first Support-line SELL after entry → next open; −15 % hard stop kept; 60-bar cap; no ATR trail. x = R_OTT − R_Book, paired | + | STOP if mean x ≤ 0 |

k = 3, α = 0.05/3 = 0.0167 one-sided.

**Measure.** H1/H2: M = Book60 raw % minus the same-day market mean (decides) and A2 vs date × price band × ATR quintile (must also be ≥ +0.19). H3: paired difference per trade row.

**Bar (2004-21 pooled, MINE 2004-12 + VERIFY 2013-21, purged).**
- H1/H2 SUPPORTED = verdict_v3 SUPPORTED (M ≥ +0.19, block bound > 0, ≥ 200 days, ≥ 100 tickers) AND A2 ≥ +0.19 AND M > 0 in MINE and VERIFY AND ≥ 12/18 years M > 0. Otherwise verdict_v3 SUPPORTED/WEAK → WEAK, else NULL.
- H3 SUPPORTED = mean x ≥ +0.19 AND block bound > 0 AND x > 0 in MINE and VERIFY AND ≥ 12/18 years AND ≥ 200 days AND ≥ 100 tickers. WEAK = x ≥ +0.095 with day bound > 0.

HOLDOUT 2022-26 descriptive. Nothing changes in the Brain / exits / chart; SUPPORTED → forward seal proposed.
Descriptive: raw / median / % up, eras, bands, years, SPY regime, top-20 removed, trend control (ret60 cell), close vs MAvg, ret60 terciles; H3 per setup, per band, exit-reason shares, hold, R per hold day.
