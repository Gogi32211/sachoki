# AR_013_ACTIVIST_13D_DRIFT — NULL (autonomous, seal `fbcbc7c728df5f31`)

**Question.** After an initial Schedule 13D (an investor crossing 5 % with intent to influence) is filed on a company, does the stock — bought at the open of the second session after the filing date — out-perform the matched opportunity set over the Book 60-bar trade, and more so in low-dollar-volume (low-salience) names?

**Mechanism.** An activist 5 % stake signals an intervention (board seats, payouts, a sale) whose value the market prices only partly at filing; holders who sell into the filing-day pop lose to those who hold while the campaign unfolds (Brav-Jiang-Partnoy-Thomas 2008). It persists because campaign outcomes are uncertain and the filing is low-salience, especially for small/mid caps that few analysts follow.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_13D | + | MINE | 1129 | 0.533 | -1.668/-1.826 | 0.09818 | 5/9 | 824 | 919 | PASS |
| H1_13D | + | VERIFY | 1680 | 0.545 | -3.134/-1.659 | 0.15377 | 4/9 | 1071 | 1422 | NULL (α_j 0.00204) |
| H2_13D_LOW | + | MINE | 479 | 0.347 | -2.142/-1.826 | 0.29174 | 5/9 | 411 | 432 | STOP |

Alpha-investing wealth after this study: 0.008157. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
