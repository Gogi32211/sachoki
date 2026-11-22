# ZONE_ACCUM_V1 — 0 SUPPORTED · H4 WEAK (ACC < REACC) · H2/H3 NULL · H1/H5 NULL by data contract

Seal 60b8d4bf66048b45 (spec 1459fc89, features/contract 5a45777a). 158,195 zone-v2 UP exits, full Book21, Book60 market-excess, cells year × band × ATR q × $vol q × zone-length tercile.

| H | VERIFY 2013-21 D | median G+ / G− | block / day bound | years | MINE | HOLDOUT | verdict |
|---|---|---|---|---|---|---|---|
| H1 TURN Q5−Q1 | — | | | | | | NULL (contract: split agree 0.37 < 0.90, coverage 0.60 < 0.80; not read) |
| H2 RELVOL Q5−Q1 | −0.25 | −1.25 / −1.55 | −1.01 / −0.79 | 6/9 | +0.06 | −0.14 | NULL (first-test STOP), not monotone |
| H3 NETACC Q5−Q1 | +0.24 | −0.69 / −1.63 | −0.43 / −0.24 | 6/9 | −0.16 | −0.29 | NULL |
| H4 ACC − REACC | **−1.41** | −5.94 / −1.34 | +0.07 / **−0.28** | 8/9 neg | −0.56 | −0.84 | **WEAK** (block bound misses at α/2 0.005) |
| H5 | — | | | | | | NULL (contract) |

- ACC (after ≥ 40 % / ≥ 60-bar decline, below EMA200) exits: vs all exits VERIFY −1.34 (1/9 yrs), median −5.9; but median 60-bar run-up 15.7 % vs 10.5 % and P(raw60 ≥ 30 %) 9.0 % vs 5.3 % → bigger moves both ways, worse mean = lottery, not quality.
- REACC (uptrend pause) vs all: MINE +0.55 (8/9), VERIFY +0.27 (7/9), HOLDOUT +0.38 — small, consistent (cf. RS law).
- ACC < REACC in every band and liquid-500 (VERIFY −1.3..−2.1). Deeper decline = worse (60 %+ VERIFY −1.82, 1/9).
- Post-hoc: high RELVOL inside ACC zones VERIFY −2.73 (1/9) — more volume after a crash = supply, not accumulation.
- Re-slice of old zone studies by TYPE (post-hoc, RESLICE.json): GC_ZONE_UP failure lived in ACC (VERIFY −2.72); WINNERS: ACC has the most top-decile winners (16.6 % vs 8.7-11.7 %) at median −4.7.
