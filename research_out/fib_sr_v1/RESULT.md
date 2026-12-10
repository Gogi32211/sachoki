# FIB_SR_V1 — RESULT: 0/2, both STOP (first test). Fibonacci levels are not special support / resistance

Seal `6f9eed046cfc1a3c` (spec 2ad343c9). Run 2026-12-11. Liquid-500, 1D.

| | MINE 04-12 | VERIFY 13-21 | PROD 22-26 |
|---|---|---|---|
| **H1** fib − neighbouring placebo ratios (hold, pp) | **+0.32** → STOP | +0.08 (bound −0.26) | 0.00 |
| H1 the same on the shuffled null | −0.33 | −0.11 | +0.29 |
| **H2** $Fib − $round (hold, pp) | **+1.27** → STOP | −0.10 (bound −1.22) | +0.65 |
| H2 $Fib − $odd · $round − $odd | −0.32 · −1.59 | −1.88 · −1.78 | +0.30 · −0.36 |

## Hold rate by retracement ratio (VERIFY): flat
- 33 % 48.1 · **38.2 % 47.8** · 44 % 46.9 · **50 % 46.7** · 56 % 47.1 · **61.8 % 47.0** · 67 % 47.1 · 72 % 46.9 · **78.6 % 47.1** · 85 % 46.5.
- The shuffled null is ~45 % at every ratio.

## Reading
- **No Fibonacci bump.** Price holds at 61.8 % as often as at 56 % or 67 %, in every window.
  - What is real: **any level of a real swing holds ~2-3 pp more often than in a random walk**, at every depth.
  - That is a general swing / support property, not a Fibonacci one.
- **No zone-to-zone magnet.** After a failed touch, reaching the next deeper level happens no more often than on the null (real 50-65 % ≈ null 52-67 % per level). The differences across levels are spacing (geometry).
- **Dollar Fibonacci numbers are ordinary numbers.** $21 / $34 / $55 / $89 hold like $30 / $50 / $75 and like odd numbers ($37.3, $63.7).
  - Round numbers themselves are not stronger either: −1.6 / −1.8 pp vs odd in 2004-21.
- **Consistent with the earlier work:**
  - harmonics, where the Fibonacci ratios made things worse;
  - pivots, where hold ≈ geometry.
  - Fibonacci keeps its one useful role as the $21-89 quality band.
- **Money after a touch:** fib − placebo +0.02 / +0.02 / +0.03 pp, i.e. ≈ 0.
