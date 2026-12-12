# VOLUME_ONLY_EXIT_V1 — 0/1 NULL (seal 514bdb3291cd3962; the first test STOPPED: MINE −0.21, threshold −0.25)

**Heavy-volume ▭ exits that close near the ceiling did worse than normal-volume exits at the same distance in every window of both
universes. The sealed first test stopped on liquid-500 MINE, which came in at −0.21 against a −0.25 threshold, so the verdict is NULL.**

| sample | MINE 2004-12 | VERIFY 2013-21 | HOLDOUT 2022-26 | pooled 2004-21 |
|---|---|---|---|---|
| **liquid-500 (test)**, D vs market | **−0.21** → STOP | −0.84 (block ub −0.16) | −0.23 (ub +1.1) | −0.53 (block ub −0.02) |
| liquid-500, raw D | −1.02 | −0.31 | −0.18 | −0.66 |
| ranks 501-2000 (origin, descriptive) | −0.94 | −0.41 | −0.38 | −0.69 (block ub −0.31) |

- **Liquid-500 arm sizes:** VOL_ONLY 3,517 vs NEITHER 8,691 (2004-21). VOL_ONLY: raw median −0.03 %, win 49.9 %. NEITHER: +1.10 %, 53.5 %.
- **Years:** 12/18 negative. **Eras:** −0.39 / −0.24 / −0.55 / −1.28 (2004-07 / 08-12 / 13-17 / 18-21).
- **Price bands:**

  | band | D |
  |---|---|
  | < $21 | +0.38 |
  | $21-89 | −0.97 |
  | ≥ $89 | +0.05 |

- **Mechanism (hindsight):**
  - VOL_ONLY exits both fail a little more often (17.5 % vs 16.5 %) and run away more often (24.7 % vs 21.7 %). They are more volatile, not simply failing.
  - The close position does not explain it: clv < 0.5 gives −0.46, ≥ 0.5 gives −0.54.
  - The volume × distance grid is not monotone, and its 2022-26 cells are all positive.
- **Formal reading:**
  - The STOP is final for this hypothesis on historical data. The sign is negative in all 8 windows across both universes, but the magnitude is small and unstable.
  - Possible next steps, the user's decision: a forward seal on liquid-500, a display-only ⚠️ chip with this caveat, or close.
