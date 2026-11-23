# AR_010_VOLUME_RETURN_DYNAMICS — STOP (autonomous, seal `bbfbf329a20d3500`)

**Question.** Among the day's liquid 5-day losers (bottom decile) traded on abnormally high volume (top tercile of 5-day / prior-60-day volume), do small-$-volume (high information asymmetry) names under-perform and large-$-volume (low asymmetry) names out-perform the rest of the eligible universe over the Book 60-bar trade, with price band and ATR-quintile matched?

**Mechanism.** Volume accompanying a price fall is either liquidity/hedging selling — which reverses, paying the liquidity providers who absorb it — or informed selling — which continues, so the uninformed dip buyers lose to informed sellers. Information asymmetry decides which dominates (Llorente et al. 2002; Campbell-Grossman-Wang 1993); it persists because dip buyers cannot tell the two apart in real time and liquidity provision in opaque names is capital-constrained.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_ASYM_VOL_LOSER | − | MINE | 93853 | -0.018 | -3.369/-1.802 | 0.46811 | 5/9 | 2219 | 3940 | STOP |
| H2_LIQUID_VOL_LOSER | + | MINE | 77933 | 0.237 | -2.155/-1.82 | 0.11438 | 5/9 | 2206 | 1690 | STOP |

Alpha-investing wealth after this study: 0.010202. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
