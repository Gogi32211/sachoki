# AR_008_DOWNSIDE_BETA — NULL (autonomous, seal `b3e81c0dbe82aaf1`)

**Question.** Do stocks in the day's top decile of 252-day downside-minus-upside beta (vs the equal-weight liquid market) out-perform, and the bottom decile under-perform, the rest of the eligible universe over the Book 60-bar trade, with total volatility matched by the ATR-quintile cell?

**Mechanism.** Loss-averse investors pay up for stocks that hold up when the market falls and shun those that crash with it; holders of high relative-downside-beta stocks are compensated by crash-averse buyers who overpay for insurance-like names (Ang, Chen & Xing 2006). Persists because it is a priced preference for downside protection, not an error; defined on the ASYMMETRY so it is not the beta level of AR_005.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_DNBETA_TOP | + | MINE | 452591 | -0.049 | -3.424/-1.688 | 0.58328 | 4/9 | 2136 | 3546 | STOP |
| H2_DNBETA_BOTTOM | − | MINE | 454237 | -0.32 | -2.825/-1.736 | 0.09318 | 6/9 | 2131 | 3339 | PASS |
| H2_DNBETA_BOTTOM | − | VERIFY | 559936 | -0.027 | -3.089/-1.54 | 0.45631 | 6/9 | 2194 | 3877 | NULL (α_j 0.002552) |

Alpha-investing wealth after this study: 0.010202. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
