# P89_FOLLOW_V1 — RESULT: STOP (first test). "Use what works while it works" is ANTI-predictive here

Seal `2dc643d6c790f1ba` (spec 8e2ab3d4 + amendment 1 bbf4ec6c, before any outcome). Run 2026-12-10.
17 P89 arms of P89_LADDER_V1, liquid-500, monthly state from each arm's own trailing-12-month market-excess M (matured events only).

## Verdict
- The rule fails on its claimed side: **ON months are worse than OFF months.**
  - MINE Δ −0.09 → STOP (first test bar +0.19).
  - VERIFY −0.51, HOLDOUT −0.19.
- **No Brain change.**

| | MINE 05-12 | VERIFY 13-21 | HOLDOUT 22-26 |
|---|---|---|---|
| Δ = ON − OFF, L = 12 (equal-weight arms) | −0.09 (7/17 arms +) | **−0.51** (4/17 +) | −0.19 (4/17 +) |
| years with Δ < 0 | 8/8 | **9/9** | 5/5 |
| block bound (5 %, lower) | −0.32 | −0.79 | — |
| placebo (1000 circular shifts): p95 / observed percentile | +0.20 / 38 % | +0.21 / **0 %** | — |
| what a trader gets: ON mean M vs always | −0.06 vs −0.01 | **−0.22 vs −0.00** | +0.17 vs +0.25 |
| L = 6 | −0.29 | −0.68 | +0.69 |
| L = 24 | −0.45 | −0.47 | −0.21 |
| Book60 (Book exit with the 15 % stop + ATR trail) | −0.17 | −0.39 | +0.16 |
| the rule on ALL liquid P89 | +0.04 | −0.22 | −0.44 |
| PC version (arm vs the rest of P89) | −0.13 (6/17) | −0.34 (0/17) | −0.32 (6/17) |

Per arm, VERIFY ON − OFF:
- **Worst:** G6 −2.80, U3 −1.48, P3_SAME −0.99, BREADTH −0.66, COUNT −0.61, FLY −0.57.
- **Only positive:** H_L +0.19, HL_STRONG +0.10, FRI34 +0.06, VBO +0.02.

## Notes (post-hoc)
- **After a good 12 months, a P89 arm did worse in the next month than after a bad 12 months.**
  - This holds in every year 2013-26.
  - VERIFY −0.51 lies below all 1000 circular-shift placebos.
  - It is the opposite of the claimed side, so it is post-hoc. Only a new sealed test on an independent setup family can claim "trade a setup after a bad year". The 17 arms here share most of their P89 events.
- **The arms are not 17 independent votes.** The rule on all P89 shows the same sign (VERIFY −0.22, HOLDOUT −0.44). It is a P89-level reversal of trailing market-excess.
- **The stop does not rescue it.** Book60 with the stop is −0.39 in VERIFY.
- **Consistent with earlier work:**
  - SIG_MEMORY_V1: trailing 6-12 m → next 3 m was +0.07 pp, WEAK.
  - Edge-setup year-to-year autocorrelation was −0.04.
