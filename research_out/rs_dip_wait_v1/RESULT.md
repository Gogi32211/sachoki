# RS_DIP_WAIT_V1 — 0/2 SUPPORTED (both WEAK): in held-RS stocks waiting for a dip is not better than buying at once

Seal `3f5e21fbcbc08286`. Universe ≥ $8 and ≥ $10M/day, percentage points before costs; pooled = 2004-21 decides.

| test | pooled (block bound) | 2004-12 | 2013-21 | 2022-26 (reported) | years + | verdict |
|---|---|---|---|---|---|---|
| **H1** RS stock in a dip vs RS stocks not in a dip, 20 days (52,367) | **+0.15** (−0.06) | +0.18 | +0.12 | +0.32 | 13/18 | WEAK — under +0.19, bound under 0 |
| **H2** wait up to 20 days for the dip vs buy at once, 40 days (29,839) | **+0.21** (−0.01) | +0.09 | +0.30 | −0.02 | 13/18 | WEAK — bound under 0 |

Neither first test stopped. By the spec the line is closed: no other dip, pullback, wait length or horizon on RS stocks.

## Why H2 is not a timing effect (descriptive, all years)
- The same waits shuffled among the decision days of the year give +0.24 [+0.10, +0.39]; the real dip minus the shuffled wait is −0.09 [−0.23, +0.03].
  The dip carries no timing information here. The positive number comes from the waiting money: a stock whose RS has just reached 21 days
  lagged the average RS stock by 0.22 over 40 days.
- The dip came (with RS intact) in 23 % of the cases: +3.56 there, −0.87 in the other 77 %.
- 10 % losses fall from 16.5 % to 7.2 %, but because most of the money stays in a broad basket, not because of the dip.

## H1 descriptive (all years)
- Dip in RS21 +1.45 % raw (win 56.6 %) vs +0.72 % (54.3 %) for RS stocks without a dip; −10 % losers 1.3 pp fewer, +10 % winners the same.
- Same day and volatility: +0.03 median (2004-21); without the 20 best tickers +0.09 [−0.02, +0.19]; winsorised +0.21 [+0.11, +0.30].
- Against the whole market +0.51 [+0.38, +0.64]; against dips without RS21 +0.34 [+0.15, +0.54] → RS is the part that adds, the dip adds little on top (post-hoc).
- Minus SPY with dividends +0.16 [−0.02, +0.34] before costs, about −0.14 after 0.30.

Noise checks before the seal: four random-price runs gave H1 −0.09 / +0.01 / +0.03 / −0.08 and H2 +0.02 / 0.00 / +0.08 / −0.08; a planted +1 pp was found.
No live rule, score or mark was changed.
