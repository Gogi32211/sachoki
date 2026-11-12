# RSI_COIL_RETEST_V1 — H1 WEAK, H2 / H3 NULL (0/3 SUPPORTED)
seal 9e2a2bfc0215b2d1 · Book60, 2004-21 decides (MINE 2004-12 / VERIFY 2013-21), HOLDOUT 2022-26 descriptive

| test | MINE | VERIFY | 2004-21 | bound | HOLDOUT | verdict |
|---|---|---|---|---|---|---|
| H1 signal (35-70 coil, push ≥ 55, retest < 50, 2nd reclaim of 50): M | +0.13 | +0.15 | **+0.14** (raw +1.14, median −0.06, up 49.8 %, n 260k, 4,403 days) | block −0.02 · day +0.04 · 12/18 years | +0.33 | **WEAK** |
| H2 signal − plain (coil reclaim without push and retest) | −0.26 | +0.59 | +0.20 | block −0.13 · 9/18 | +0.17 | NULL (STOP) |
| H3 signal − nocoil_pp (push and retest, RSI left 35-70) | +0.27 | −0.02 | +0.11 | block −0.12 · 13/18 | +0.62 | NULL |

**Notes.**
- **H1 is positive in every window but small.** It sits below the +0.19 bar, and the block bound is just below 0. Eras: works 2004-07 (+0.23) and 2013-17 (+0.21), flat in 2008-12 and 2018-21. Median M −1.38: a tail effect, not a typical trade.
- **Above the known factors: none.** Fama-MacBeth with 9 controls: +0.11 (t 0.6) / −0.04 (t −0.2). The small edge is the factor mix of these bars, not the pattern.
- **Neither ingredient adds by itself.**
  - The push-and-retest flips sign between windows (−0.26 / +0.59).
  - The coil helps in 2004-12 only (+0.27 / −0.02).
- **Plateau (signal M):** 0.11-0.17 across all variants (hi65, lo30/40, N 15/30, push 60). It is stable but small everywhere.
- **Bands:** < $21 +0.62 · $21-89 +0.12 · ≥ $89 −0.82.
- **User examples:** COKE 2025-09-30 Book60 raw +37.8 %, AMD 2026-04-01 +164 %. These are top-tail cases of a pattern that fires on ~43 % of all 50-reclaims; the median signal returns ≈ 0.
