# AR_034_SIGNED_JUMP_VARIATION — STOP (autonomous, seal `36c515ab47a57976`)

**Question.** Holding the 21-session intraday return fixed (day quintile of Σ21 intraday log return), does the relative signed jump variation RSJ = (good − bad realised semivariance)/(total) from 1h bins rank next-60-bar Book excess: top decile (variance from upside jumps = lottery) under-performs, bottom decile (variance from downside jumps) out-performs?

**Mechanism.** Upside intraday jumps make a stock look like a lottery ticket and draw attention-driven retail buying that overprices it; downside-jump variance is crash risk that holders demand a premium for. Lottery buyers lose to arbitrageurs who short slowly (short-sale costs, limits to arbitrage); downside-jump holders are paid for bearing the risk. Persists because the source of variance is invisible on daily bars and skew preference is stable.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_RSJ_TOP | − | MINE | 446119 | -0.089 | -1.856/-1.787 | 0.19396 | 5/9 | 2224 | 4569 | STOP |
| H2_RSJ_BOTTOM | + | MINE | 459179 | -0.195 | -1.867/-1.786 | 0.9836 | 3/9 | 2238 | 4577 | STOP |

Alpha-investing wealth after this study: 0.00267. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
