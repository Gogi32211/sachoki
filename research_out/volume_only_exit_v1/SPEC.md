# VOLUME_ONLY_EXIT_V1 — heavy volume but a short ▭ exit (veto side; sealed 2026-12-13, k = 1)

**Plan approved:** user 2026-12-13, "ki, daiwye am gegmit".

## Origin
The idea came out of EXPLOSIVE_BREAK_V1 after the fact. On ranks 501-2000 (2004-21), the volume-only exits came out at −0.54 vs the
market and the exits with neither condition at +0.15. In HOLDOUT the two were +0.06 and +0.44.

## Replication sample
The liquid-500 ▭ up exits (BOX_RETEST_PATH_V1 events: 22,939 exits, 2004-26, data contract PASS). On this sample the volume ×
distance cell was never computed. Earlier work saw only the all-exit E1 means and the runaway-model quintiles.

## Arms
| arm | definition |
|---|---|
| VOL_ONLY | volume ≥ 1.5× the previous 20-day average **and** close < 1.4 ATR above the ceiling |
| NEITHER | volume < 1.5× **and** close < 1.4 ATR above the ceiling |

## H1 (side −, α 0.05)
- **Statistic:** D = mean M2(VOL_ONLY) − mean M2(NEITHER). The raw D is reported next to it.
- **Inference:** joint calendar block bootstrap (mean block 20) on the upper bound.
- **First test:** STOP if MINE 2004-12 D > −0.25.
- **SUPPORTED** needs all of these on VERIFY 2013-21:
  - D ≤ −0.5;
  - raw D < 0;
  - block upper bound < 0;
  - ≥ 12/18 years with D < 0 (2004-21);
  - VOL_ONLY ≥ 200 days and ≥ 100 tickers.
- **WEAK:** D ≤ −0.25 with a day-cluster upper bound < 0.
- Otherwise **NULL**.

## Descriptive
- Volume steps × distance bins.
- VOL_ONLY split by close position.
- Later status shares (hindsight).
- Years, eras and price bands.
- The origin sample (ranks 501-2000) with the same contrast.
