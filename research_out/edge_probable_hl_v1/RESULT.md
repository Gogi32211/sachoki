# EDGE_PROBABLE_HL_V1 — 0/3 NULL (all STOPPED at the first test)

Seal `0c128e5c87e71b40` · Protocol v2.1 · 2.39 M edge ticker-days 2004-2021-09 (13.7 % at a real-time candidate HL).

| Test | FIT 2004-08 (in-sample) | MINE 2009-12 | VERIFY 2013-21 | VERIFY block bound | years | verdict |
|---|---|---|---|---|---|---|
| H1 Edge at candidate HL | −0.19 | +0.13 | +0.04 | −0.09 | 6/9 | NULL (STOP) |
| H2 … P(HL) top tercile | +0.04 | +0.14 | +0.07 | −0.07 | 7/9 | NULL (STOP) |
| H3 … P(HL) bottom tercile (veto) | −0.37 | **+0.52** | +0.02 | +0.39 | 4/9 | NULL (STOP) |

x = A2 − the same setup's yearly mean. The P(HL) model itself WORKS out of sample (VERIFY candidate-HL bars by tercile: became an
HL 23.3 / 31.3 / 45.7 %, HL→HH 13.4 / 19.8 / 29.6 %) — the sequence statistics do predict the structure. But inside an Edge fire
the probable-HL ticker-days earn the same as any other fire of that setup (+0.07 vs +0.00 for fires not at a candidate HL).
Structure prediction ≠ Book payoff, now also on top of validated setups.
