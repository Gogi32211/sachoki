# VOL7_SEQ15_V1 — PHYS_SEQ15_V1's rule on the VOL7 rows (sealed 2026-11-03, k = 6, side +)

**Rows** (production vol7_build on the 20-year store, 2004-2021, joined to Book21 100 %):
- **MR**: M0..M6, the level of volume / median20.
- **SG**: σ0..σ6.
- **CONS**: MR − σ ≤ −2 (Σ+), within ±1 (agree), or ≥ +2 (MR+).

The transition and jump tokens are functions of MR's own order, so they are not a separate row.

**Families.** 3 rows × {3-bar, 5-bar} = 6.

**Everything else is identical to PHYS_SEQ15_V1:**
- the target: +15 % before −15 % within 60 bars, stop first, minus the date × band × ATR-quintile cell;
- ATR ≤ 10 %;
- the windows: MINE 2004-12, VERIFY 2013-21-09, purged;
- the top 5 % per family against 2,000 random selections, pooled;
- the per-sequence bar: VERIFY ≥ +3 pp, a day-cluster bound > 0 at 0.05 / number selected, MINE > 0, VERIFY A2 > 0,
  ≥ 100 tickers.

**Prior.** The VOL7 single-level ladder was NULL over 20 years (the M6 veto was data quality). PHYS_SEQ15_V1 was
NO_SEQUENCE_PASSES.
