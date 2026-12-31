# AR_048_ABNORMAL_DAYTIME_REVERSAL — STOP (autonomous, seal `3c7019b630a54d6f`)

**Question.** Does a stock whose up-opens were sold down during the day unusually often in the last 21 sessions, compared with its own previous 252 sessions, out-perform over the next Book 60-bar trade?

**Mechanism.** Overnight buying is mostly attention / noise demand, so daytime arbitrageurs learn to sell into every up-open. When they do it unusually often they also sell on days when the overnight move carried real good news, i.e. they over-correct. These daytime sellers lose to holders and to those who buy from them, as the price later recovers. Persists because the arbitrageur cannot tell news from noise at the open and discounts the chance of news.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_AB_NR_HIGH | + | MINE | 420949 | -0.021 | -1.721/-1.802 | 0.60588 | 5/9 | 2041 | 4489 | STOP |

Alpha-investing wealth after this study: 0.001709. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
