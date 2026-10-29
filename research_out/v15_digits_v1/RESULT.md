# V15_DIGITS_V1 — result (SPEC e86bd59 · one run 2026-10-29) — **0 / 10 SUPPORTED, 0 WEAK**

Same frame and design as V15_DU_V1: 12.98 M eligible bars, shape-controlled A2r, MINE 2004-12 + VERIFY 2013-21, HOLDOUT 2022-26 descriptive.
HI = the digit ≥ MINE p90 · LO = ≤ MINE p10 · each vs the middle 80 %.

| digit | first test (MINE D10−D1, ρ) | HI Δ (MINE / VERIFY, years) | LO Δ (MINE / VERIFY, years) | HOLDOUT HI / LO |
|---|---|---|---|---|
| O (opening 15 min) | −0.61, ρ −1.00 → pass | −0.24 (−0.37 / −0.14, 14/18) | +0.21 (+0.24 / +0.19, 11/18) | −0.34 / −0.05 |
| M (largest middle block) | +0.06, ρ 0.44 → STOP | +0.06 | −0.01 | −0.24 / +0.09 |
| C (closing 15 min) | −0.14, ρ 0.13 → STOP | +0.03 | −0.03 (+0.16 / **−0.71**) | +0.10 / **−4.22** |
| Δ = M − C | +0.12, ρ 0.01 → STOP | 0.00 (+0.13 / −0.20, 6/18) | +0.02 | **−1.63** / +0.18 |
| ΔO = O − M | −0.52, ρ −0.93 → pass | −0.25 (−0.41 / −0.13, 14/18) | +0.13 | −0.07 / −0.06 |

## Reading
- **O and ΔO** have a real dose-response (monotone ladders): a heavy open under-performs and a light open out-performs.
  - The tails are only −0.25 / +0.21 pp (bar 0.5).
  - The effect halves from MINE to VERIFY and is gone in HOLDOUT.
  - This is the fade-strength law again; it is not big enough to act on.
- **M:** nothing.
- **C, Δ and V15_DU's Δu share one recent tail: an abnormally light last 15 minutes.**
  - In 2004-12 it is neutral (C LO +0.16).
  - It turns negative in 2013-21 (−0.71) and strongly negative in 2022-26 (C LO −4.2 on 51 k bars; Δ HI −1.6; Δu LO −1.55).
  - It is era-dependent: MINE has the opposite sign, so it fails the sealed rules.
  - Descriptively, the recent "heavy open / light close" weakness is mostly the light close.
- No 15m digit earns a colour or a gate. The display stays as it is.
