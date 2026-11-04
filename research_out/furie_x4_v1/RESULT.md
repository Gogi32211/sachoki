# FURIE_X4_V1 — 0/2, both STOP (seal 5016126a47e9b84f)

Universe: Book21 2004-26, 13.8 M eligible bars with all four FURIE scales (30.5 M rows built, parity with backend/furie.describe
9,747/9,747 exact), AMD excluded. 20-bar cooldown. TA = A2 − same-date same-128-arrow mean.

| | arm | side | MINE A2 / TA | VERIFY A2 / TA | HOLDOUT A2 | pooled MINE+VERIFY | verdict |
|---|---|---|---|---|---|---|---|
| H1 | ⇈3+ (≥ +2σ on ≥ 3 of 4 scales) | + | +0.19 / +0.18 | −0.27 / −0.32 | −0.46 | −0.07, 10/18 y, block −0.39 | **STOP** (MINE < +0.25) |
| H2 | ↑↑↓↓ (12·32 up, 64·128 down) | − | +0.10 / +0.04 | −0.04 / −0.07 | −0.20 | +0.03, 10/18 y | **STOP** (MINE wrong side) |

AMD (the selection ticker) for reference: ⇈3+ MINE −5.95 (n 4), VERIFY +12.2 (n 7), HOLDOUT +19.6 (n 5) — the AMD "all eras +" was
a handful of events on a winner stock.

Descriptive (universe, mean A2 MINE / VERIFY / HOLDOUT): the sign is the REVERSE of the AMD case — mild mean reversion, all small:
z128 ≥ +2 −0.12 / −0.41 / −0.32 (TA −0.29 / −0.60 / −0.24), z64 ≥ +2 −0.06 / −0.29 / −0.13, ⇈2 −0.13 / −0.42 / −0.21;
z64 ≤ −2 +0.12 / +0.16 / +0.18, ⇊2 +0.17 / +0.13 / +0.24, z12 ≤ −2 +0.12 / +0.25 / +0.24; ↓↓↓↓ +0.20 / +0.15 / +0.02,
↑↑↑↑ −0.17 / −0.15 / −0.00. Pullback shapes (↓↓↑↑, 12↓ 128↑) ≈ 0. Same law as the book: fade strength, buy weakness, ≤ 0.6 pp.

features.py was rewritten after sealing and BEFORE any outcome was read (the pinv version took 13-44 s per ticker): same algebra
via the projection basis, parity 100 % exact.
