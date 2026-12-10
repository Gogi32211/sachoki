# PIVOT_LTF_V2 — RESULT: 0/3 NULL. 15m tells whether a new HH / LL holds; it does not pay

Seal `d642e4a5b6c6dc72` (spec f77cf88c). Run 2026-12-11. 195,039 swing-level breaks (3-3 pivots, liquid-500).

| | MINE 04-12 (screen) | **VERIFY 13-21 (decides)** | PROD 22-26 |
|---|---|---|---|
| H1 fake % late-push Q1 → Q5 | 54.7 → 61.9 | **53.6 → 59.7 (+6.1 pp ✓)** | 54.4 → 57.8 |
| H1 money Q1 − Q5 | +0.38 | **+0.10** (bound −0.21) → NULL | −0.03 |
| H2 fake % next-morning bottom → top tercile | 73.2 → 43.6 | **72.4 → 41.0 (−31 pp ✓; without k=1 −17)** | 71.8 → 40.7 |
| H2 money: CONFIRMED, 10:30 entry | −0.27 | **−0.24** (3/9) → NULL | −0.53 |
| H3 late-push LL as a long (Q5 − Q1-4) | +0.25 | **−0.05** (bound −0.36) → NULL | −0.14 |

## Reading
- **Whether a new HH / LL holds is readable out of sample.**
  - The strongest sign is the next session's first hour: 41 % vs 72 % fake, the same in all three windows.
  - The break day's late-push score adds about 6 pp. A new LL with a late push is fake 64 % of the time vs 55 %.
- **Holding for 5 sessions is not a 20-session return.**
  - Buying after a strong morning confirmation is again WORSE (−0.24 / −0.53). This replicates the box-exit pattern: pullback > chase.
  - The late-push LL as a long was in-sample only.
- **The user's "fast arrival → reversal" is geometry.**
  - Stage 1: a fast arrival at a swing level is slightly LESS often fake, and the shuffled null shows the same gradient.
