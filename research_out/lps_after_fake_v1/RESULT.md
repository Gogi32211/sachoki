# LPS_AFTER_FAKE_V1 — RESULT: 0/2, both STOP (first test)

Seal `e1bb2405090dd313` (spec 5063ddb0). Run 2026-12-11. Liquid-500, 20,973 TR LPS events.
PC = LPS-after-fake minus LPS-without-fake, same band × ATR cell, h20 market-excess.

| | MINE 04-12 | VERIFY 13-21 | HOLDOUT 22-26 | verdict |
|---|---|---|---|---|
| **H1** LPS after a fake **UP** exit (n 684 / 668 / 390) | −0.06 (3/9) | **−0.56** (2/9) | −0.23 | STOP; pooled −0.31, bb −0.86 |
| **H2** LPS after a fake **DOWN** exit = spring → LPS (n 985 / 769 / 384) | **−0.46** (4/9) | +0.28 (6/9; top-20 out −0.64) | **+1.03** | STOP |
| H2 Book60 | −0.83 | +1.45 | +3.81 | — |
| LPS without a fake, vs market | +0.04 | +0.17 | +0.04 | — |

## Reading
- **H1: the user's idea "fake breakout up → LPS → buy" is worse than a plain LPS in every window.**
  - Eras 2004-07 +0.03, 2008-12 −0.13, 2013-17 −0.55, 2018-21 −0.58.
  - After a failed upthrust, a "higher low" is more often a pause before weakness (LPSY / distribution) than support.
  - Post-hoc, this is a veto lead.
- **H2 (spring → LPS, the AMD 2026 path) flips by era.**
  - Negative 2004-12. Positive 2013-26, strongly so in 2022-26 (Book60 +3.8).
  - 2013-21 hangs on the top tickers (top-20 out −0.64).
  - It is the same 2013 regime shift as SPRING_BO_RETEST (MINE +0.04 / VERIFY +0.74) and TR_SPRING (H2 era flip): dip-buying in rising markets after 2013.
  - Forward-only.
- **LPS alone ≈ the market** (+0.04 / +0.17 / +0.04). This confirms WYCK_TRIG_HIST.
