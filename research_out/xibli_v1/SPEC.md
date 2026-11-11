# XIBLI_V1 — sealed 2026-11-11 (Protocol v3, k = 3)

**Origin.** User 2026-11-11: physics laws (Timoshenko, *Theory of Structures*) for a new signal family named XIBLI. Own Pine
`261111_GAP_ACC` reviewed: 3 defects, v2 written (`pine/261111_GAP_ACC_v2.pine`: BRK armed by the previous bar's score; HOLD
only after the selling-climax window). Plan approved: "ki, daiwye".

**Question.** After a ≥ 5 % gap-down (or a selling climax) and an accumulation base:
- **H1 BRK** — breakout above the base high on ≥ 1.5× volume, armed (score[1] ≥ 50);
- **H2 HOLD** — quiet retest of the panic low (within 3 %), close back in the upper half, volume < average, after bar 5;

do they beat the same-day market by ≥ +0.19 pp (Book60, entry next open) on 2004-21, and more than ordinary days of the
same bases?
- **H3 (physics)** — on HOLD events: LONG base (≥ 30 bars) minus SHORT base (6-15 bars), same cell. **+ = stored energy**
  (the Pine's thesis), **− = Euler buckling** (P_cr ∝ 1/L²: a longer column is weaker). Two-sided.

**Seen before.** Physics rows 0/15 and 0/100; CHARGED (dry-up subtracts); base breakouts −0.22; SPRING_BO_RETEST 0/2;
Coil-Floor +0.56 (cousin). Event counts were seen before sealing (no outcomes): brk 726, hold 282,920, control 1,840,750.

**Data.** Book21 stitched 1D frame (split-adjusted, no duplicates, to 2026-10-28). `features.py` = bar-by-bar Pine v2 port,
default inputs, causal. Control = live-base bars (age > 5, every 3rd, not an event).

**Measure.** M = Book60 raw % minus same-day market mean. Δ = M minus the cell mean (year × price band × ATR quintile) of
the base-day control.

**Windows.** MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26 (counts: sign required). Purged 60-bar horizon.

**First test (final).** H1/H2 STOP if > 80 % of events sit within ±5 bars of a Coil-Floor / Spring fire, or MINE M < +0.19.
H3 STOP if |MINE Δ| < 0.19.

**Bar.** H1/H2 SUPPORTED = verdict_v3 SUPPORTED on 2004-21 (M ≥ +0.19, block bound > 0 at α 0.0167, ≥ 200 days, ≥ 100
tickers) + MINE and VERIFY M > 0 + Δ ≥ +0.10 in MINE and VERIFY + HOLDOUT M > 0 (≥ 100 events). Without Δ → BASE_NOT_SIGNAL.
H3: ENERGY / EULER when |Δ| ≥ 0.19 with the block bound (α 0.0083) on that side and MINE, VERIFY agreeing; else NULL.

**Action.** Nothing changes in the Brain / V4 / board. SUPPORTED → forward seal proposed to the user.
