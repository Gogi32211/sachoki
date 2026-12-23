# AR_040_PROSPECT_THEORY_VALUE — NULL (autonomous, seal `50a8f9d947c592e0`)

**Question.** Holding the past 36-month return fixed, does the prospect-theory value TK of a stock's monthly return history rank next-60-bar Book excess: top decile (history looks attractive) under-performs, bottom decile (history looks unattractive) out-performs?

**Mechanism.** Investors represent a stock by the distribution of its past monthly returns and evaluate it with loss aversion and probability weighting. Buyers drawn to attractive histories overpay and lose to arbitrageurs; holders of unattractive histories sell too low to patient buyers. Persists because the representation changes slowly and the trade is slow and needs shorting.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_TK_HIGH | − | MINE | 278264 | -0.299 | -1.523/-1.815 | 0.0154 | 6/7 | 1561 | 1814 | PASS |
| H1_TK_HIGH | − | VERIFY | 471625 | 0.171 | -0.479/-1.651 | 0.88762 | 3/9 | 2194 | 2347 | NULL (α_j 0.000534) |
| H2_TK_LOW | + | MINE | 272977 | 0.013 | -3.372/-1.708 | 0.4791 | 3/7 | 1526 | 1685 | STOP |

Alpha-investing wealth after this study: 0.002136. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
