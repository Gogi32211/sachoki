# CONE_CAL_V1 — H1_CAL CALIBRATED · H2_FAT PASS · H3_STATE NULL (seal `497a0b6e888e235e`)

First test: B's MINE 80 % coverage 79.2 (h20) / 79.2 (h30), inside 78-82, so no STOP.

| h | window | B cov50 | B cov80 | B cov90 | below q10 / above q90 | A cov80 | C cov80 | pinball A−B | B−C |
|---|---|---|---|---|---|---|---|---|---|
| 20 | MINE 05-12 | 49.1 | 79.2 | 89.4 | — | 78.3 | 79.0 | +0.051 (bound +0.018) | −0.000 |
| 20 | VERIFY 13-21 | 50.4 | 79.9 | 89.6 | 10.0 / 10.2 | 77.6 | 79.8 | +0.071 (bound +0.061) | +0.003 (bound +0.002) |
| 20 | HOLDOUT 22-26 | 48.6 | 79.5 | 90.0 | 10.4 / 10.1 | 78.6 | 79.6 | +0.093 | +0.005 |
| 30 | VERIFY | 50.3 | 79.7 | 89.4 | 9.9 / 10.4 | 77.1 | 79.6 | +0.091 | +0.005 |
| 30 | HOLDOUT | 48.6 | 79.5 | 90.0 | 10.3 / 10.2 | 78.1 | 79.5 | +0.121 | +0.008 |

**Vol buckets (VERIFY, B cov80).**
- h20: 79.8 / 79.5 / 79.9 / 79.4 / 81.2
- h30: 79.1 / 79.4 / 80.0 / 79.0 / 81.0
- All within ±2 pp.

**Years (h20, B cov80).** 15 of 17 within ±4 pp. The misses are 2008 (72.6) and 2007 (75.9). In market shocks the cone is too narrow.

**Notes.**
- **Price < $8.** B under-covers (cov80 77.4 VERIFY, 76.9 HOLDOUT; left tail 11-12.5 %). C, which has price band in its state cells, is calibrated there (80.1 / 79.7).
  - C's pinball gain is ~0, so H3 is NULL as sealed.
  - The pricing-band calibration of C is a pre-defined method read on VERIFY. It is descriptive, not a sealed claim.
- **Split-seam sensitivity.** Dropping windows with any 1-day |lr| > ln 2 leaves cov80 at 80.0 / 79.7, so seams don't matter.
- **Censoring.** 0.9 % (h20) and 1.3 % (h30) of rows are lost to series ending before t+h. Delistings, so the left tail is slightly under-sampled.
- **No direction.** The state tilt adds nothing to sharpness, which matches the closed direction nulls. The cone is a range tool.
- **Code fix after seal.** The windows loop tried to unpack the "purge" key and crashed before any verdict was computed. The fix was a loop over MINE/VERIFY/HOLDOUT only, outcome-blind.
