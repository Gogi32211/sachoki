# AR_004_RETURN_SEASONALITY — STOP (autonomous, seal `d245330258392152`)

**Question.** Do liquid stocks whose returns in the same calendar month were highest over the previous 1-5 years (top SEAS decile), bought in the first 5 trading days of that month, out-perform the rest of the eligible universe over the Book 60-bar trade — and do the bottom-decile stocks under-perform?

**Mechanism.** Recurring, firm-specific, non-informational demand (fiscal-year earnings/dividend calendars, recurring fund flows, tax and window-dressing trades) pushes the same stocks the same way in the same calendar month each year; those who trade against the recurring flow earn a premium from those who must trade on schedule. It persists because each seasonal flow is small per stock and the signal needs years of history per month (Heston & Sadka 2008; Keloharju, Linnainmaa & Nyberg 2016).

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_SEAS_HI | + | MINE | 86496 | -0.269 | -3.194/-1.806 | 0.89782 | 4/8 | 430 | 3189 | STOP |
| H2_SEAS_LO | − | MINE | 86856 | 0.282 | -2.395/-1.82 | 0.95141 | 2/8 | 430 | 3504 | STOP |

Alpha-investing wealth after this study: 0.012761. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
