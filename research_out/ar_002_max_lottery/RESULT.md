# AR_002_MAX_LOTTERY — NULL (autonomous, seal `87bdf96973d0b90b`)

**Question.** Do stocks in the day's top decile of MAX21 (largest single-day return of the last 21 days) under-perform the rest of the eligible universe over the Book 60-bar trade, with total volatility already matched by the ATR-quintile cell?

**Mechanism.** Investors with lottery preferences overpay for stocks that recently showed one extreme up-day; arbitrage against them is costly (shorting, idiosyncratic risk), so the overpricing decays slowly. Because A2 is measured inside the ATR-quintile cell, the test isolates the SHAPE of volatility (one big up-day = positive skew) rather than its level.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_MAX_TOP | − | MINE | 490339 | -0.688 | -4.362/-1.561 | 0.0002 | 9/9 | 2255 | 4939 | PASS |
| H1_MAX_TOP | − | VERIFY | 579234 | -0.151 | -5.264/-1.332 | 0.22775 | 4/9 | 2194 | 5691 | NULL (α_j 0.003995) |

Alpha-investing wealth after this study: 0.015964. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
