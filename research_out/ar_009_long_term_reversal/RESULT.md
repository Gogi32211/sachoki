# AR_009_LONG_TERM_REVERSAL — STOP (autonomous, seal `6edc421b018a6e16`)

**Question.** Do stocks in the day's bottom decile of the 12-month return that ended one year ago (months 13-24, last 12 months skipped) out-perform, and the top decile under-perform, the rest of the eligible universe over the Book 60-bar trade, with price band and ATR-quintile matched?

**Mechanism.** Extrapolating investors over-react to long runs of bad/good news and push prices past value; patient contrarian capital that holds multi-year losers is paid when fundamentals mean-revert (De Bondt & Thaler 1985; Lakonishok-Shleifer-Vishny 1994). Persists through career risk: managers will not hold ugly multi-year losers. Formation months 13-24 so the 12-month momentum window (AR_007 showed losers keep losing) is excluded.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_LTR_LOSER | + | MINE | 364446 | -0.183 | -3.411/-1.704 | 0.78684 | 3/8 | 1797 | 3061 | STOP |
| H2_LTR_WINNER | − | MINE | 363115 | 0.424 | -2.722/-1.765 | 0.96601 | 4/8 | 1827 | 2745 | STOP |

Alpha-investing wealth after this study: 0.010202. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
