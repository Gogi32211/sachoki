# AR_012_CAPITAL_GAINS_OVERHANG — STOP (autonomous, seal `f518cc2f3e8ceba5`)

**Question.** Inside the same day's 12-1-month momentum quintile, do stocks in the top decile of Grinblatt-Han capital-gains overhang (price far above the volume-weighted cost basis) out-perform, and the bottom decile under-perform, the rest of the eligible universe over the Book 60-bar trade, with price band and ATR quintile matched?

**Mechanism.** Disposition investors sell winners too early and hold losers; their selling keeps stocks with large unrealized gains below fundamental value (and their reluctance keeps losers above it), so the gap closes slowly — holders and momentum traders gain at the expense of disposition sellers. Persists because the disposition effect is a stable investor behaviour and the cost basis is unobservable.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_CGO_HIGH | + | MINE | 414531 | 0.047 | -2.348/-1.785 | 0.44511 | 5/9 | 2027 | 4507 | STOP |
| H2_CGO_LOW | − | MINE | 423141 | 0.013 | -3.236/-1.711 | 0.5243 | 3/9 | 1997 | 4311 | STOP |

Alpha-investing wealth after this study: 0.010202. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
