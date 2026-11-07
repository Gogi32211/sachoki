# AR_003_INDUSTRY_LEAD_LAG — NULL (autonomous, seal `299e0757330c50a5`)

**Question.** Do small (bottom-half dollar-volume) stocks of an industry whose large firms led the cross-section of industries over the last 21 days, and which have not yet followed their leaders, out-perform the rest of the eligible universe over the Book 60-bar trade — and do the mirror laggards of the weakest industries under-perform?

**Mechanism.** Information about an industry is priced first in its large, widely followed firms; investors with limited attention (and analysts who neglect small firms) update the small members late, so the small firm's price catches up to the leaders' move over the following weeks (Hou 2007). The late updaters trade at stale prices against the informed; it persists because small, neglected stocks are costly to arbitrage.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_LAG_UP | + | MINE | 158119 | 0.455 | -1.859/-1.825 | 0.0034 | 8/9 | 2206 | 2285 | PASS |
| H1_LAG_UP | + | VERIFY | 237357 | 0.245 | -2.401/-1.634 | 0.12817 | 7/9 | 2194 | 3316 | NULL (α_j 0.003193) |
| H2_LAG_DOWN | − | MINE | 163203 | -0.131 | -1.902/-1.824 | 0.22016 | 5/9 | 2213 | 2325 | STOP |

Alpha-investing wealth after this study: 0.012761. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
