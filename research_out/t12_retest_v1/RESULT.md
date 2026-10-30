# T12_RETEST_V1 — RESULT · 0/7 (deciding first test STOP)

Sealed 8221cf9; one run (run.py). Codes, L and line5 joined from the stitched DB on 21.7 M frame bars (shape-ok 97 %).

**First test (MINE): STOP.** No MINE statistic reaches 0.5. Best: R3 +0.26, R5 +0.17, S1 +0.16.

| test | n M∪V | mean A2 / Δ | median | MINE / VERIFY / HOLDOUT | bound | years > 0 | verdict |
|---|---|---|---|---|---|---|---|
| R1 oversold-reversal family | 1,891 | −0.41 | −1.43 | −0.20 / −0.60 / **+1.49** | −1.26 | 7/18 | NULL |
| R2 family + L5 entry (old "+4.40") | 164 | **−1.91** | −2.44 | −3.62 / −0.82 / +0.24 | −3.94 | 6/18 | NULL |
| R3 T12·L46·PS-R2L, RSI 30-45 | 7,490 | +0.02 | −1.11 | +0.26 / −0.20 / −0.17 | −0.45 | 9/18 | NULL |
| R4 T11·L46·PS-R2L, RSI 30-45 | 1,387 | −0.09 | −1.47 | −0.37 / +0.20 / +0.52 | −1.19 | 10/18 | NULL |
| R5 T12·L46 zone BO − control BO | 29,177 vs 271,759 | +0.12 (+0.05 vs −0.07) | — | +0.17 / +0.09 / +0.56 | −0.19 | 11/18 | NULL |
| S1 T12 | 92,756 | +0.10 | −1.05 | +0.16 / +0.04 / +0.07 | −0.10 | 12/18 | NULL |
| S2 T12 − T5 | 92,756 vs 346,409 | +0.08 | — | +0.05 / +0.11 / −0.25 | −0.10 | 11/18 | NULL |

**Descriptive.**
- R5: 44 % of T12·L46 zones are broken DOWN first (control 48 %).
- R1 by entry code: T11 −0.58, T12 −0.31. By entry L: L5 −1.91 · L46 −0.63 · L25 +0.27. The old ordering (L5 best, L25 worst) is reversed on 2004-21.
- R1 by price band: $8-21 −1.72, $21-89 +0.20, ≥ $89 −0.26.
- S1 T12 by RSI: < 30 +0.30, 30-40 +0.23, 40-50 +0.05, 50-60 0.00, 60-70 +0.11, ≥ 70 +0.41. Flat.
  - By L: L46 +0.14, L25 +0.18, L5 −0.24.
  - By line5: VX-PS-R2L +0.51 (n 7.8 k), PS +0.33, PB-R2D −0.22. Small, post-hoc.
- The HOLDOUT of R1 (2022-26 = the discovery era) is +1.49, so the old finding is a 2021-26 regime result that does not exist on 2004-21.

**Reading.**
- T12 is a bottom-type bar (T12_DESC_V1), but on its own and in every old recipe it is worth ≈ 0 on 20 years.
- The old L5 entry sharpener is backwards.
- Flag for the user (no change made): the Edge board "🎯 Oversold reversal FAMILY" section (`z11_t11_scan.py`) and its entry-L scoring (L5 +12, L46 +7) rest on R1 / R2, which fail here. They are candidates for watch / context status, in the same way as z11t11 was demoted on 10-26.
