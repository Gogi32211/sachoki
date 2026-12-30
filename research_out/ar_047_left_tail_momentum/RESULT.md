# AR_047_LEFT_TAIL_MOMENTUM — NULL (autonomous, seal `cd46a83e7f93e1b3`)

**Question.** Among equally volatile stocks, does a stock with an unusually heavy left tail of daily returns over the past year (1st percentile, VaR1) under-perform over the next Book 60-bar trade?

**Mechanism.** Investors treat a stock's big past losses as one-off and underestimate that large losses tend to repeat. Holders and dip-buyers of such stocks overpay and lose to those who sell to them, as further bad news arrives. Persists because the names are costly to short and are held by inattentive retail investors.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_LEFT_TAIL | − | MINE | 433005 | -0.416 | -2.173/-1.755 | 0.0056 | 6/9 | 2058 | 3526 | PASS |
| H1_LEFT_TAIL | − | VERIFY | 532910 | -0.446 | -1.797/-1.501 | 0.0058 | 7/9 | 2194 | 3823 | NULL (α_j 0.000427) |

Alpha-investing wealth after this study: 0.001709. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
