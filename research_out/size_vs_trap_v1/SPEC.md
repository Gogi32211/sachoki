# SIZE_VS_TRAP_V1 — sealed spec (2026-11-01, user "ki, daamtkice da daiwye")

Our long signals lag SPY / IWM (hedged every-fire book −0.75 / trade). Is that SIZE (the signals pick small, illiquid names that
lag the index anyway) or a TRAP (the signals pick bad moments even among comparable stocks)?

Pool = RANK_POOL_V1's (registry long setups, edge_hist v1+v2 fires, spine pick per ticker-day, Book21 rows, b.ok), 2004-2021.
Outcome R2 = Book21 trail_v2 return (entry next open, all costs). **SX = R2 − mean R2 of every eligible bar on the same day in
the same ADV$ quintile (20-day dollar volume, cross-sectional per day) × price band × ATR quintile** — a size-matched control.
Windows (purged): MINE 2004-01-02..2012-12-31, VERIFY 2013-01-02..2021-09-30.

## T0 (MINE)
Trap continues only if mean SX ≤ −0.3. **STOP** otherwise, labelled "SIZE" (|SX| < 0.3) or "SIGNALS ADD VALUE" (SX ≥ +0.3).

## Main (k = 2)
- H1 TRAP — pooled SX ≤ −0.5, block bound < 0 (one-sided), MINE and VERIFY < 0, ≥ 12/18 years < 0.
- H2 TRAP ZONES — setups with ≥ 500 MV events whose SX ≤ −0.5 in MINE and in VERIFY (listed; they become B2's targets).
Placebo: the same tickers on random other eligible days (±250 bars, 200 draws) → mean SX distribution.
Descriptive always (also on STOP): SX by ADV quintile, price band, era, setup; raw R2 of the pool vs its size cell; the share
of the pool in the bottom ADV quintile. Nothing changes in the Brain without the user's yes.
