# P89_LADDER_V1 — RESULT: STOP (first test), 0/16 screen survivors (17 arms with H_L)

Seal `d80559701207e099` (spec commit 3bea89f7). Run 2026-12-10. Liquid-500, h20, PC = M − the same-cell base mean.

## Verdict
- The ladder P89 (P2 / P3 / P50 on the 3 bars before) is **worse** than the other P89 bars of its cell in MINE 2004-12.
  - Mean −0.23, median −0.34, 3/9 years. → STOP.
- **No AMD co-signal passed the MINE screen.** The bar was ≥ +0.5, ≥ 6/9 years, plateau.
- Nothing was carried to VERIFY. **No Brain change.**

| arm (vs the rest of P89, same cell) | MINE 04-12 | VERIFY 13-21 | HOLDOUT 22-26 |
|---|---|---|---|
| H_L ladder | −0.23 (3/9 yrs) | +0.07 | +0.18 (median −0.24) |
| BREADTH (day ≥ p90 P89 share) | +0.23 (median −0.14, 3/9) | +0.16 | +0.71 |
| HL💪🏆 ▽△ | +0.20 (6/9) | −0.17 | +0.90 |
| FRI34 | +0.17 (median −0.31) | −0.00 | +0.79 |
| L34 | +0.11 | −0.11 | −0.11 |
| P3 same bar | +0.01 | +0.23 | +0.15 |
| U3 | **−0.69 (1/9)** | −0.33 | +0.37 |
| FLY | −0.24 | −0.18 | +0.05 |
| COUNT (count3 ≥ 7 vs ≤ 3) | −0.29 | +0.16 | **+1.21 (median +1.17)** |
| AMD-like: ladder ∧ count3 ≥ 7 ∧ breadth ≥ p90 | −0.33 (n 175) | +0.62 (n 78) | +1.89 (n 59) |
| all liquid P89 vs market | +0.03 | −0.04 | −0.11 (median −0.50) |

## Notes (post-hoc, descriptive)
- **"Many signals agree" on a P89 (COUNT)** works by year only in 2020 +0.89, 2021 +0.89, 2022 +1.65, 2023 +2.04 and 2026 +3.59.
  - 2004-19 was mixed to negative: 2008 −0.66, 2011 −1.07, 2016 −0.64.
  - That is the period the marks were designed on and the period the user sees cases in. It is an era / design-period effect, not something 2004-21 supports.
  - It could only become a forward read from 2027.
- **U3 on the P89 window** is negative in almost every year 2004-20, then positive 2021-26. This is the same momentum-era flip (memory: dip-vs-momentum flips 21-23 → 24-26).
- **The extreme tier** (count3 ≥ 9, like AMD's 11 / 12) is noise: MINE +1.07 (n 105), VERIFY −0.98 (n 93).
- **Co-signals without a P89 vs with one** (same bar, M vs market): no consistent sign. The marks carry no stable extra value on a P89.
- **P89 itself ≈ 0** again: +0.03 / −0.04 / −0.11.
- **Counting note (2026-12-10):** the sealed spec text says "17 items". The listed screen items are 16: 13 co-signals + P3_SAME + BREADTH + COUNT.
  With H_L that makes 17 arms. The test ran exactly the listed items.
