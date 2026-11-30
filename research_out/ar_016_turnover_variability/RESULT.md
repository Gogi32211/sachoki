# AR_016_TURNOVER_VARIABILITY — STOP (autonomous, seal `5ded8d1f2e1138a5`)

**Question.** On the first trading day of each month, among the day's liquid names, do stocks whose coefficient of variation of the last 12 non-overlapping 21-bar dollar-volume blocks is in the top decile inside their dollar-volume-level quintile under-perform (and bottom-decile names out-perform) the rest of the eligible universe over the Book 60-bar trade, with price band and ATR-quintile matched?

**Mechanism.** Stocks with erratic trading activity are the ones that receive episodic attention spikes: attention-driven buyers pay up during the bursts and lose to steady holders / liquidity providers when the burst fades, while steadily-traded names are held by a stable clientele and not overpriced. Chordia-Subrahmanyam-Anshuman found the CV of trading activity NEGATIVELY priced after controlling for its level — the opposite of a liquidity-risk premium — so it persists as a behavioural overpricing that short constraints protect.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_CV_HIGH | − | MINE | 20659 | -0.204 | -2.662/-1.822 | 0.15877 | 5/9 | 99 | 3165 | STOP |
| H2_CV_LOW | + | MINE | 21155 | -0.142 | -1.122/-1.829 | 0.84243 | 4/9 | 97 | 2337 | STOP |

Alpha-investing wealth after this study: 0.008157. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
