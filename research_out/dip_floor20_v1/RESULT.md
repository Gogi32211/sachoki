# DIP_FLOOR20_V1 — 2/2 SUPPORTED: a dip under the 20-day closing low inside an uptrend beats other stocks; it does not beat SPY after costs

Seal `c769406d53ae2489`. Stock-days outside the day's 1,500 most traded (≥ $8, ≥ $3M/day), never measured with this rule before. First day of the dip,
next open, 20 trading days, percentage points before costs. 59,766 events, 4,933 dates, 5,729 tickers.

| test | pooled (block bound) | 2004-12 | 2013-21 | 2022-26 | years + | verdict |
|---|---|---|---|---|---|---|
| **H1** vs the average stock of the same universe, same day | **+0.55** (+0.38) | +0.48 | +0.52 | +0.71 | 21/23 | SUPPORTED, all 5 eras |
| **H2** vs uptrend stocks, same day and volatility | **+0.35** (+0.19) | +0.40 | +0.31 | +0.37 | 20/23 | SUPPORTED, all 5 eras |

First test passed (MINE +0.48 ≥ +0.10). Pre-set "tradeable" label (H1 bound > 0.30 cost): true (+0.377). It compares with this universe, not with SPY.

## Against SPY (descriptive; SPY dividends added, the stocks' own dividends are not in the bars)
- Dip minus SPY +0.04 [−0.13, +0.22] before costs, −0.26 [−0.43, −0.08] after 0.30. The universe itself is −0.55 behind SPY, so the dip only fills the gap.
- Seen top-1500 stocks: +0.05 [−0.22, +0.30] before costs. Stock dividends (roughly 0.1 per 20 days, not measured) do not change the conclusion.

## Descriptive
- Raw +1.08 % (median +0.89, win 54.8 %) vs +0.31 % (51.5 %) for all rows. −10 % losers 1.5 pp fewer than uptrend stocks; +10 % winners the same → smaller losses, not bigger winners.
- The median advantage is small: +0.14 vs market, −0.01 vs uptrend stocks. H1 / H2 without the 20 best tickers +0.46 / +0.26; winsorised +0.54 / +0.37.
- Came back above the floor instead: +0.33 / +0.15 → waiting for the return is not better. All dip days: +0.60 / +0.39.
- Bands: $8-21 +0.32 / +0.22, $21-89 +0.67 / +0.44, ≥ $89 +0.59 / +0.24.
- Bought at the next close +0.50 / +0.31. Without the 50 busiest dip days +0.53 / +0.35. Each date counted once +0.26 / +0.27.

## Audit of a contradicting number (audit.py, after the result)
The spec's "strict" subset (no seen bar within 20 bars) gave +0.18 / −0.02. The subset is badly designed: it looks 20 bars AHEAD too, and a stock that enters the
top 1500 in that time made +5.86 % on average, so it removes future winners from the arm only. Past-only condition: +0.57 / +0.36. Both ways but on the controls too: +0.63 / +0.54.

## Limits
Same calendar as the discovery sample, so not fully independent. No live rule, score or mark was changed.
