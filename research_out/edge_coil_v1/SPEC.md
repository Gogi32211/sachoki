# EDGE_COIL_V1 — does oscillator compression strengthen or weaken the Edges we already have?

Plan approved 2026-12-16 ("ki, daluqe da gaushvi"). Protocol v3, k = 2, α = 0.025, two-sided (side = MINE sign), seed 20261124.

## Data contract
- **fires.parquet:** 5,155,190 (atom, Book21 row) pairs, 107 historical EDGE:* atoms, 2004-01-02 .. 2021-09-30. Lake→Book21 match is 100 %, with 0 duplicate (atom, row).
- **Unique fire rows:** 2,364,640. Contract PASS with warnings. The only warning is the table's own right edge; outcomes come from Book21, which runs to 2026-10, and are purged by `in_window`.
- **Compression:** identical to coil_up_v1/features.py (sealed 7b730a027e78ab5c). Kept fires are Book21 ok, have all four RSIs on the fire bar, and have the compression state known on every bar t−10..t. This applies to both arms.
- **Shares:** C10 9.4 %, CF10 3.8 % of fires.

## Hypotheses
| | arm | control (same atom, same cell = atom × month × ATR split) |
|---|---|---|
| H1 | C10: compression on the fire bar or the 10 bars before | not C10 |
| H2 | CF10: C10 and pos60 < 0.2 | not C10, pos60 < 0.2 |

- x = M − the mean M of the cell's controls (≥ 2 controls).
- Each atom gets equal weight. An atom counts only if it has ≥ 20 arm fires in the window.

## Tests
- **First test:** MINE 2004-12 |Δ| < 0.25 → STOP, applied to each hypothesis separately.
- **SUPPORTED** needs all of:
  - side·Δ VERIFY ≥ 0.19;
  - block bound beyond 0;
  - ≥ 12/18 years with the side;
  - beyond the placebo p95 (200 within-cell label shuffles);
  - ≥ 200 days and ≥ 100 tickers.
- **WEAK:** ≥ 0.10 and day bound beyond 0.
- **Else NULL.**
- **Windows:** MINE 2004-01-02..2012-12-31 · VERIFY 2013-01-02..2021-12-31. There is no HOLDOUT, because the historical atoms end in 2021-09.
- **Descriptive:** per-atom table.

## Known weakness
- **Atoms overlap within families** (e.g. Zone-Retest variants). Weights are equal per atom, not per family.
- **Fires without intraday RSIs are dropped.** Coverage is 63-84 % per year.
- **The prior for a conditioner is null.** Compression showed no direction or size by itself, and the earlier booster studies were 0/1, 0/9 and 0.

## Review
Independent review 2026-12-16: no blocker. Should-fix applied: unknown compression state is no longer counted as a control. Features rebuilt.

Noted:
- EDGE atom causality relies on edge_hist_v1/v2;
- the 12/18 year count includes the MINE years.
