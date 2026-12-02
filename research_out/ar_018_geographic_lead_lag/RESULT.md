# AR_018_GEOGRAPHIC_LEAD_LAG — NULL (autonomous, seal `6987ceb5608c7405`)

**Question.** When a stock's same-city peers in OTHER industries (2-digit SIC ≠ own) rose (fell) most over the last 21 sessions, does the stock — bought at the next open on a Friday — out-perform (under-perform) the matched opportunity set over the Book 60-bar trade?

**Mechanism.** City-level news (local economy, labour, real estate, local fund flows) hits every firm headquartered there, but analysts and most investors are organised by sector, not geography, so the news is priced first in some local firms and only later in co-located firms of other industries; sector-specialised holders of the laggard trade late against locally informed traders. Persists because the industry structure of coverage is stable.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_GEO_UP | + | MINE | 49501 | 0.279 | -1.423/-1.83 | 0.0218 | 7/9 | 442 | 1152 | PASS |
| H1_GEO_UP | + | VERIFY | 64851 | 0.395 | -1.45/-1.661 | 0.0018 | 7/9 | 431 | 1711 | NULL (α_j 0.001305) |
| H2_GEO_DOWN | − | MINE | 49855 | 0.385 | -1.199/-1.831 | 0.9994 | 1/9 | 433 | 1162 | STOP |

Alpha-investing wealth after this study: 0.005217. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
