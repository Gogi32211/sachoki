# AR_031_LAST_HOUR_INSTITUTIONAL_FLOW — STOP (autonomous, seal `bdb1c503e33eac99`)

**Question.** Does the persistence of the LAST-30-MINUTE return over 21 sessions (closing-flow drift, t-like Σ/√Σ²) rank next-60-bar Book excess: bottom decile (persistent closing selling) under-performs, top decile (persistent closing buying) out-performs?

**Mechanism.** Institutions execute near the close (VWAP/close benchmarks, index and fund flows, MOC orders) while retail trades the open and midday. A stock that keeps being sold in the last 30 minutes for weeks is being distributed by institutions to the less-informed holders; persistent closing buying is accumulation. Retail holders lose as the institutional supply/demand continues. Persists because the closing-flow imbalance is invisible on daily bars.

| arm | side | stage | n | Δ A2 pp | median arm/base | p block | years | days | tickers | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1_LH_BOTTOM | − | MINE | 463261 | 0.239 | -1.513/-1.863 | 0.9888 | 2/9 | 2236 | 4476 | STOP |
| H2_LH_TOP | + | MINE | 461188 | -0.341 | -2.199/-1.789 | 0.9992 | 2/9 | 2225 | 4583 | STOP |

Alpha-investing wealth after this study: 0.003338. 2022-26 not computed (vault). Bands / years / robustness in RESULT.json.
