# COILFLOOR_AGE_V1 — 1/3 SUPPORTED: H2 SUPPORTED · H1 WEAK · H3 STOP

**Seal:** 4b0075c8913c749b

**Universe.** Untouched: outside that day's liquid-500 and outside today's S&P 500. 10.5 M rows, 12,021 tickers, 104,806 Coil-Floor fires on 4,933 tickers.

**Measure:** h20 from the next open, in %.

| test | MINE 2004-12 | VERIFY 2013-21 | pooled | block bound (α 0.0167) | years | HOLDOUT 2022-26 | verdict |
|---|---|---|---|---|---|---|---|
| **H2** CF in SPY up-regime minus CF in down-regime (vs market) | +0.74 | +0.85 | **+0.78** | **+0.026** | 10/15 | +1.02 | **SUPPORTED** |
| H1 young zone (10-59 d) − same-day old zone (≥ 60 d) | +0.40 | +1.04 | +0.68 | −0.032 (day bound +0.35) | 14/18 | +0.73 | WEAK |
| H3 RS-vs-SPY held > 60 d − same-day RS below | −0.20 | +0.01 | −0.11 | −0.62 | 12/18 | +0.05 | STOP (first test) |

## H2 by regime

Coil-Floor vs the market, mean (median):

| regime | MINE | VERIFY | HOLDOUT |
|---|---|---|---|
| up | +0.75 (+0.50) | +0.76 (+0.47) | +1.75 (+1.35) |
| down | +0.01 (+0.17) | −0.09 (0.00) | +0.73 (+0.78) |

- **Coil-Floor pays only in an SPY up-regime.** In a down-regime it is about the market, except in 2022-26.
- **Down-regime days are few:** 571 in MINE (mostly 2008-09, 2011-12) and 194 in VERIFY (2015-16, 2018 Q4, 2020). That is only a handful of independent bear episodes, and the block bound clears 0 by only +0.026.
- **It may not be specific to Coil-Floor.** No other dip setup was measured as a control. Earlier notes say dip-buys fade in bear regimes in general (memory: regime timing).

## H1 details

- **MINE is fragile.** Mean +0.40, but day-mean −0.41 and +0.03 with the top-20 tickers removed. The plus comes only from stocks below $21 (+1.40); stocks ≥ $89 are −1.76. Young zone vs market in MINE: +0.00.
- **VERIFY is strong.** +1.04, day-mean +0.74, top-20 removed +0.53, A2 +1.71.
- **HOLDOUT is weaker.** Mean +0.73, median 0.02, top-20 removed −0.03.
- **Eras.** Works 2008-12, 2013-17 and 2018-21; flat 2004-07. One year carries 32 % of the edge.

## H3

On the untouched universe the descriptive liquid-500 RS-age split does not replicate. The proxy is RS vs SPY; the fire already requires the sector RS to be intact.

Nothing changes in the app or the Brain.
