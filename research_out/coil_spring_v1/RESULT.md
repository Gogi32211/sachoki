# COIL_SPRING_V1 — 0/2 NULL (seal 3a3b70b78d5d86b8)

First test PASSED (MINE M +1.80 ≥ +0.25), then VERIFY reversed sign → both hypotheses NULL.

| | MINE 2004-12 | VERIFY 2013-21 | block bound (V) | placebo p95 | HOLDOUT 2022-26 (descr.) | median x M∪V | verdict |
|---|---|---|---|---|---|---|---|
| H1 arm vs market (M) | **+1.80** (n 375) | **−0.66** (n 252) | −2.59 | +1.31 | +2.53 | −0.96 | NULL |
| H2 arm − non-compressed spring | +2.30 | −1.73 | −4.49 | +1.88 | +2.40 | −0.03 | NULL |

Years H1 positive: 15/23 (2013-15, 2020-22, 2025 negative). Days M∪V 474, tickers 409.

Descriptive (plain %, from next open):
| group | M MINE / VERIFY / HOLDOUT | 40 d median | 40 d up % | MFE40 / MAE40 med | 10-bar up-first |
|---|---|---|---|---|---|
| arm (COIL_SPRING) | +1.80 / −0.66 / +2.53 | +2.9 % | 59 % | 11.6 / −8.0 | 52 % |
| ctl (spring, no compression) | −0.22 / +0.24 / +0.99 | +2.3 % | 58 % | 8.9 / −6.8 | 50 % |
| late (deep / slow reclaim) | +0.12 / −1.34 / +1.00 | +1.7 % | 56 % | 9.6 / −8.4 | 51 % |
| up (compressed, exit up first) | +1.06 / +0.99 / +2.34 | +1.3 % | 54 % | 8.3 / −6.8 | 50 % |

Notes
- Era flip like SHELF_BREAK_V1: positive 2004-12 and 2022-26, negative 2013-21. The median is negative over M∪V → the MINE mean is tail-driven.
- Compression enlarges the swing (MFE 11.6 vs 8.9) but not the direction (10-bar 52/45 ≈ coin).
- Post-hoc (not tested): the 'up' group (compressed floor, first exit up) is ≈ +1 in all three windows — the only stable cell here; could become a NEW sealed hypothesis. RSI new low below the box min: n 18, too small.
