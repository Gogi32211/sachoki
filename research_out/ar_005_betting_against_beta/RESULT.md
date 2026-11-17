# AR_005_BETTING_AGAINST_BETA — STOP (autonomous, seal `c1579a1c9e9131df`)

**Question.** Do stocks in the day's top decile of 252-day beta (vs the equal-weight liquid market) under-perform, and the bottom decile out-perform, the rest of the eligible universe over the Book 60-bar trade, with total volatility already matched by the ATR-quintile cell?

**Mechanism.** Leverage-constrained investors (mutual funds, retail, benchmarked managers who cannot borrow) take market exposure by overweighting high-beta stocks instead of levering low-beta ones, so they overpay for high beta and the security market line is too flat; the arbitrageurs who would lever low-beta are themselves funding-constrained, so it persists (Frazzini & Pedersen 2014). Inside A2's ATR-quintile cell the beta spread is mostly the correlation component, which Asness-Frazzini-Gormsen-Pedersen (2020) show carries the effect on its own.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_BETA_TOP | − | MINE | 449501 | -0.181 | -4.173/-1.619 | 0.26775 | 5/9 | 2116 | 2006 | STOP |
| H2_BETA_BOTTOM | + | MINE | 451238 | -0.319 | -0.91/-1.967 | 0.91522 | 3/9 | 2098 | 2085 | STOP |

Alpha-investing wealth after this study: 0.012761. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
