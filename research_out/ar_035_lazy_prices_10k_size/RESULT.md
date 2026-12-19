# AR_035_LAZY_PRICES_10K_SIZE — STOP (autonomous, seal `6a0c20e7248905ec`)

**Question.** Does a large year-over-year change in the size of a company's complete 10-K submission (top quintile of |Δ ln size| vs its own previous 10-K) predict next-60-bar Book under-performance (veto), and a near-identical 10-K (bottom quintile) out-performance (booster)?

**Mechanism.** Firms change their annual report mainly when something changes for the worse (new risks, litigation, restructuring); investors skim boiler-plate and miss the change, so holders of 'changers' lose to careful readers as the news resurfaces, while 'non-changers' are quietly safe. Persists because reading long filings is costly and attention is limited.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_CHANGER | − | MINE | 2023 | 0.763 | -0.537/-1.796 | 0.9926 | 0/9 | 564 | 1152 | STOP |
| H2_SAME | + | MINE | 1694 | 0.325 | -0.613/-1.796 | 0.27095 | 5/9 | 534 | 1084 | STOP |

Alpha-investing wealth after this study: 0.00267. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
