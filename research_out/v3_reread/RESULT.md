# V3 RE-READ (A) — every lake signal under Protocol v3 (descriptive, 2026-11-08)

1,999 atoms × 3 horizons. The measure is M = raw − same-day mean of all eligible bars. SUPPORTED = M ≥ +0.19, block bound > 0, ≥ 200 days, ≥ 100 tickers. Eras are reported. Old sealed verdicts are unchanged.

| horizon | SUPPORTED | of which BH q ≤ 0.05 | WEAK | clearly negative (t < −1.96, M ≤ −0.19) |
|---|---|---|---|---|
| 10 days | 284 | 247 | 191 | 248 |
| 20 days | 398 | 329 | 178 | 325 |
| Book60 | 410 | 373 | 164 | 356 |

**Caveats (why the count is high, read before using any row).**
- **Era-bound, not stable.** 357 / 373 Book60 SUPPORTED work only in 2013+ eras, and many atoms exist only from 2021-07. They are measured on the very years they were designed on (in-sample). **No atom works significantly in every era.**
- **Twins.** Many rows are the same signal under 2-4 names (x_edge_g3a_lead = uf_edge_g3a_lead = lead_g3a …).
- **Tails.** Raw medians are mostly negative (−0.2 … −1 at Book60); the means are carried by a minority of big winners.
- **Volatility.** M does not match ATR, so signals that pick volatile names keep that tilt (A2 is the matched check, shown beside). Example: Washout is M −0.48 but A2 +.
- **The worst list is partly data quality.** VOL7 M6·σ3, ⚖️ ev0, v2 HOT have raw median −15.15 = the Book hard stop on ~85 % of fires (the known VOL7 M6 data-quality issue).

**20-year signals that pass v3 at Book60** (tickers ≥ 300, first fire < 2010):

| atom | M | eras |
|---|---|---|
| U/DN U8 | +0.81 | 04-07, 13-17, 22-26 |
| 🧊 Coil-Floor | +0.60 | 04-07, 13-17, 18-21 |
| FRI43 | +0.58 | — |
| CTX BCT | +0.57 | 04-07, 08-12, 13-17 |
| CTX LDP | +0.43 | 04-07, 08-12, 13-17 |
| Wyckoff MARKUP | +0.34 | — |
| VABS BEST | +0.26 | — |
| CTX SQB | +0.26 | — |
| CTX LDC | +0.22 | — |

**CTX at 10 / 20 days (M):** BCT +0.25 / +0.35, LDP +0.22 / +0.32 and LRP +0.36 / +0.32 are SUPPORTED; SVS −0.11 / −0.13.

**Still not positive under v3:** T1 −0.17, T2G −0.15, Z2G, P89, D+L1, Spring, Atomic (≈ 0), Washout (M −0.48).

**Files.** atlas.parquet (one row per atom × horizon: raw mean / median / % up, M, A2, block lb, t, eras, v3, q).
