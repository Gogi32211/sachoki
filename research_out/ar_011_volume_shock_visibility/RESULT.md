# AR_011_VOLUME_SHOCK_VISIBILITY — STOP (autonomous, seal `7aea1b1df6ec734a`)

**Question.** Among the day's liquid names on a Friday, do stocks whose last-week volume is in the top decile relative to their prior 10 weeks, while their 5-day price move is no larger than the day's median, out-perform (and bottom-decile volume names under-perform) the rest of the eligible universe over the Book 60-bar trade, with price band and ATR-quintile matched?

**Mechanism.** A volume shock without news-sized price movement raises a stock's visibility; under limited attention and short-sale constraints the newly attracted buyers bid the price up over the following weeks, so holders who sold into the unexplained volume lose to visibility-driven demand (Gervais-Kaniel-Mingelgrin 2001; Miller 1977). Persists because attention is scarce and pessimists cannot short freely; the symmetric low-volume week means fading visibility and a discount.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_VOL_SHOCK_HIGH | + | MINE | 27380 | 0.041 | -1.377/-1.829 | 0.35273 | 5/9 | 441 | 4703 | STOP |
| H2_VOL_SHOCK_LOW | − | MINE | 57797 | -0.101 | -1.822/-1.826 | 0.15137 | 6/9 | 444 | 4963 | STOP |

Alpha-investing wealth after this study: 0.010202. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
