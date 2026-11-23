# SECTOR_ETF_SHORT_V1 — 0/3 NULL (all three first-test STOP)

Seal `609a25314574c0d3` (spec commit f5db6df6). 32 ETFs, 2004-26, ETF costs (15 bp/side, borrow 0.5 %/yr, dividend 2 %/yr).

| arm | MINE | VERIFY | HOLDOUT | pooled (median) | Δ vs same ETF other days | block bound | years + | verdict |
|---|---|---|---|---|---|---|---|---|
| S1 short after the breakdown bar | −2.67 | −3.06 | −5.16 | −2.89 (−5.68) | −0.28 | −5.20 | 2/18 | STOP |
| S2 after the failed retest | −2.43 | −2.99 | −4.86 | −2.74 (−4.80) | −0.14 | −4.96 | 3/18 | STOP |
| S3 S1 with SPY < EMA200 | −3.97 | −7.19 | −7.56 | −5.08 (−8.88) | −2.30 | −9.24 | 1/15 | STOP |
| all ETF days (reference) | −2.73 | −2.99 | −3.25 | | | | | |

- An ETF breakdown short ≈ a random ETF short (Δ −0.1..−0.3). The only positive years are 2008 (+4.6) and 2020 (+3.8).
- S3 (bear market) is the WORST: the short arrives after the fall, and the V-rebound kills it (without 2008: −8.3, hit 15 %).
- Sector −3.7 vs industry −2.5: both negative. The retest entry (S2) is slightly better than S1, but still negative.
- Verdict: the TR breakdown carries no short edge either in stocks (−3.6) or in ETFs (−2.9). Shorts stay closed; the breakdown remains at most a long-side veto.
