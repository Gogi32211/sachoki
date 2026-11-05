# RS60_VETO_V1 — 0/1 STOP (seal 08b78aa28298e911, run 2026-11-05)

First test: MINE mean x = −0.083 pp (needed ≤ −0.25) → **STOP**. Forward part not activated (needs SUPPORTED / WEAK).

| | n fires | mean x | median x | days | block bound | day bound |
|---|---|---|---|---|---|---|
| MINE 2004-12 | 105,798 | −0.083 | −2.344 | 2,191 | +0.211 | +0.040 |
| VERIFY 2013-21 | 106,985 | **+0.333** | −1.901 | 2,190 | +0.849 | +0.510 |
| pooled | 212,783 | +0.126 | — | 4,381 | +0.424 | +0.236 |
| HOLDOUT 2022-26 (prod, descriptive) | 66,899 | −0.727 | −4.374 | 1,162 | −0.065 | −0.491 |

Years negative 10/18 (2020 +3.34). x0.5 sizing lift over all fires −0.015 pp/day (slightly harmful).

Notes
- The all-stock L8.2 property (60-day reversal inside RS-intact, rank IC −0.033) does **not** transfer to Edge fires in money:
  the ladder inside RS-intact fires is q1 +0.54 · q2 +0.11 · q3 −0.13 · q4 −0.05 · q5 0.00 vs the day mean.
- Mean ≫ median everywhere (median −2 pp, mean ≈ 0): the typical 60-day winner does lag (that is what rank IC sees), but the
  right tail of the same group pays it back. A rank property is not a money veto.
- HOLDOUT −0.73 is mostly 2026 (−2.82; 2022 +0.03, 2023 −0.27, 2024 −0.58, 2025 +0.25) — post-hoc, era, not a rule.
- Per setup mixed (Parabola +0.19 on 125k, Atomic +0.50, Coil-Floor +0.87; ZRT🟢L46 −1.10, D+L1 −0.78) — post-hoc.
