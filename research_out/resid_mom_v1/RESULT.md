# RESID_MOM_V1 — RESULT: 0/3 SUPPORTED (H1 NULL STOP · H2 WEAK · H3 NULL STOP)   seal 54d141e86c21ad21

Book60 market excess (pp). RM12 = residual momentum 12-1 (SPY + sector ETF).

| test | MINE 2004-12 | VERIFY 2013-21 | HOLDOUT 2022-26 | 2004-21 | verdict |
|---|---|---|---|---|---|
| H1 top RM12 quintile vs market | −0.12 → STOP | +0.18 | +1.17 | +0.05, block −0.48, 11/18 | NULL |
| H2 RM12 top − bottom tercile inside raw-12-1 quintile | +0.24 | +0.05 | +0.92 | +0.13, block −0.20, day +0.04, 9/18 | **WEAK** |
| H3 RM12 top − bottom tercile inside RS-intact | −0.83 → STOP | −0.42 | +0.35 | −0.61, block −1.65 | NULL |

Descriptive (no verdict):
- Plateau over formation windows — RM6 (6-1): H1 +0.11 / +0.47 / +0.83, H2 +0.47 / −0.27 / +1.32, **H3 +0.78 / +0.43 / +1.78**;
  RM3 (3-1): H1 −0.05 / +0.43 / +0.45, H3 +0.01 / +0.57 / +1.95. The 12-1 window (the literature default) is the worst of the three
  for us; inside RS the 12-1 sign is even reversed while 6-1 and 3-1 are positive — POST-HOC, not a finding.
- Long holds (open t+1 → close t+H, market excess): RM12 top quintile 250 bars −0.05 → +0.05 / +1.08 / +6.53; plain raw-12-1 top
  quintile 250 bars −0.45 / +0.83 / +6.96 — momentum paid over a year only in 2013-26, mostly 2022-26 (era), and residual ≈ raw there.
- Bottom RM12 quintile −0.50 / −0.42 / −1.34 (the short side is the more consistent leg).
