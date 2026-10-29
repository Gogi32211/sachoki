# V15_DU_V1 — result (SPEC 285a86b · one run 2026-10-29) — **NULL (deciding first test STOP)**

- **Data:** 24.1 M 15m sessions from Massive 1m (all symbols 2003-26); 12.98 M eligible frame bars with Δu.
- **Cuts (MINE):** p10 = −1.15, p90 = +4.05.

## Deciding first test (MINE, shape-controlled A2r by Δu decile)
D1 −0.33 · D2 −0.13 · D3 −0.04 · D4 +0.03 · D5 +0.03 · D6 +0.07 · D7 +0.10 · D8 +0.11 · D9 +0.13 · D10 +0.05
- The ladder is monotone (Spearman 0.875), but D10 − D1 = +0.375 < 0.5 → **STOP**. Nothing else decides.

## H1 / H2 (reported; verdict forced NULL by the STOP)
| | n on | Δ A2r | MINE | VERIFY | block bound | years | HOLDOUT |
|---|---|---|---|---|---|---|---|
| H1 heavy close Δu ≥ p90 | 2.08 M | +0.05 | +0.01 | +0.07 | −0.17 | 11/18 | +0.04 |
| H2 heavy open Δu ≤ p10 | 0.77 M | **−0.35** | −0.37 | −0.33 | −0.11 (beyond 0) | 14/18 | **−1.55** |

- H2 by price band: $8-21 −0.51 · $21-89 −0.27 · ≥ $89 −0.28. The raw A2 contrast is about the same as the shape-controlled one (−0.37), so the daily bar shape does not explain it.
- **Δu ladders:**
  - VERIFY: D1 −0.33 → D10 +0.07.
  - HOLDOUT 2022-26: D1 −1.50 · D2 −0.96 · D3 −0.66 · D4 −0.38 … D9 +0.29. The ladder is much steeper in the most recent years.
- **Turn (3-3 pivot) share by decile:** D1 24.7 % → D10 16.3 % (base 18.6 %). Heavy-open days are more often pivots. This is descriptive: STATE_LEVEL_FAIR V15 showed the 15m volume adds nothing over the daily bar for pivot recognition.

## Reading
- Δu does not pass the bar.
- The consistent part is the low tail: a heavy open with a light close (Δu ≤ −1.15) under-performs by about −0.35 pp. It is the same sign in both eras and 14/18 years, and the controls show it is not daily bar shape.
- It is small, and it grows to −1.55 in 2022-26 (descriptive).
- It could only become a veto through a forward seal.
