# AR_006_PRICE_DELAY_NEGLECT — STOP (autonomous, seal `6003780c01443335`)

**Question.** Do stocks in the day's top decile of Hou-Moskowitz price delay D1 (share of their 52-week return variance explained only by LAGGED market returns) out-perform, and the bottom decile under-perform, the rest of the eligible universe over the Book 60-bar trade, with price band and ATR quintile matched?

**Mechanism.** Neglected stocks with few informed followers incorporate market-wide news late (information friction); by Merton's (1987) investor-recognition logic their holders are under-diversified and demand a premium, paid by the investors who crowd into well-known, fast-reacting names. It persists because the friction (low recognition) is itself the source and cannot be arbitraged away cheaply.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_DELAY_TOP | + | MINE | 423131 | -0.175 | -2.04/-1.809 | 0.78004 | 5/9 | 2051 | 4207 | STOP |
| H2_DELAY_BOTTOM | − | MINE | 425045 | 0.11 | -1.553/-1.856 | 0.72226 | 4/9 | 2008 | 4033 | STOP |

Alpha-investing wealth after this study: 0.012761. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
