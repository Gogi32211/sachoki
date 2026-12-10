# CONTRA_SETUP_V1 — RESULT: WEAK (right sign in both windows, not SUPPORTED)

Seal `0ce0a7faad759468` (spec 2f67f221). Run 2026-12-10. All 76 Edge setups, 2004-21, full Book21 universe.
Monthly ON = the setup's own trailing-12-month market-excess ≤ 0 (matured fires only).

## Verdict
- **WEAK.** Trading a setup after its bad year beat the same setup after a good year in both windows.
- **Why not SUPPORTED:**
  - VERIFY block bound −0.02 (not > 0).
  - Only 40/74 setups agree (bar 2/3).
  - VERIFY sits at the 79th percentile of the circular-shift placebo.
- **No Brain change.**

| | MINE 05-12 | VERIFY 13-21 |
|---|---|---|
| Δ = after bad year − after good year (equal-weight setups) | **+0.41** (52/73 +) | **+0.22** (40/74 +) |
| block bound / day bound | +0.13 / +0.18 | −0.02 / +0.01 |
| placebo (1000 shifts): p95 / observed percentile | +0.33 / 98.6 % | +0.33 / 79 % |
| trader: ON fires vs always | +0.56 vs +0.25 | +0.41 vs +0.30 |
| L = 6 / L = 24 | +0.40 / +0.29 | +0.06 / +0.22 |
| 31 families as arms | +0.10 (20/31) | +0.19 (18/31) |
| Book60 (with the stop) under the h20 states | −0.05 | +0.21 |
| liquid-500 only | +0.22 | **−0.05** |

- **Big setups (VERIFY ON − OFF):**
  - positive: G3→G3 +1.14, Zone-Retest-DiT +0.62, P55 +0.22, Zone-Retest +0.22, G3→L46 +0.17, Atomic +0.17, Parabola +0.16;
  - negative: Washout −0.31, RTB-Base −0.23 / −0.16, Coil-Floor −0.17.
- **Within each calendar year**, Δ is positive in every year 2005-21 (descriptive). Across years it is diluted.

## Reading
- **Together with P89_FOLLOW_V1, the direction is consistent:** chasing a setup's good recent year does not help. If anything, the months after a bad year are slightly better.
- **Too weak to use as a rotation tool:**
  - not clear of the block bound in VERIFY;
  - not beyond the placebo;
  - absent in liquid-500 (−0.05);
  - L = 6 almost zero.
- **Practical meaning:** do not switch validated setups off because of a bad recent year. "Stop it when it stops working" is not supported by 2004-21.
