# AR_001_OVERNIGHT_INTRADAY_TUG — NULL (autonomous, seal `9e4d16704e76e136`)

**Question.** Does the 20-day overnight-minus-intraday return split (tug of war) rank next-60-bar Book excess: top decile (overnight up, intraday down) under-performs, bottom decile out-performs?

**Mechanism.** Overnight moves are set by orders queued for the open (retail, attention, news reaction); intraday moves by institutions trading through the session. A stock pushed up overnight but sold down intraday for weeks is being distributed by the better-informed side to the less-informed one; the reverse (bought intraday, marked down overnight) is accumulation. Clientele flows are slow, so the split should persist.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_TUG_TOP | − | MINE | 490162 | -0.361 | -3.86/-1.613 | 0.0152 | 5/9 | 2255 | 5273 | PASS |
| H1_TUG_TOP | − | VERIFY | 578630 | -0.49 | -4.612/-1.395 | 0.009 | 7/9 | 2194 | 6224 | NULL (α_j 0.005) |
| H2_TUG_BOTTOM | + | MINE | 492307 | -0.207 | -2.576/-1.757 | 0.93361 | 3/9 | 2244 | 5265 | STOP |

Alpha-investing wealth after this study: 0.019975. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
