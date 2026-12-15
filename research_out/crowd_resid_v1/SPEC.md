# CROWD_RESID_V1 — does the 13F holder-share rise survive momentum? (sealed 2026-12-15)

## Data contract
- events: CROWD_13F_V1 events.parquet (sealed, unchanged): 23,715 rows, 0 duplicates, PIT mapping, coverage 88-97 %.
- mom.parquet: {"events": 23715, "lake_match": 1.0, "rs_known": 0.9964, "rs21_share": 0.3141, "r60_known": 1.0, "e200u_share": 0.6463, "dup": 0, "e200_unknown_share": 0.0103, "abs_r60_gt3 (basis seams)": 20} · all known at the close of t, entry next open (Book21).

## Test (k = 1, α = 0.05, side +)
- TOP = top quintile of Δ holder share within the event day; control = other pool events in the same cell.
- Cell = event day × ATR quintile × band × r60 tercile × RS≥21 × EMA200↑ (≥ 3 controls).
- First test: TOP's momentum overlap > 80 % → STOP; controlled 2013-23 effect < +0.25 → STOP.
- Bar: ≥ +0.19, block bound > 0, > placebo p95 → **FORWARD_CANDIDATE** (not SUPPORTED: outcome already seen). Else NULL → H2 closed.

## Descriptive
MINE/VERIFY split, HOLDOUT (with and without controls), uncontrolled 2013-23, by year / band / momentum cell, plain %, 10-bar ±1 ATR.

## Review (applied before sealing)
No blocker. test.py hashed in the spec; EMA200 unknown (<220 bars) is its own state; seam count (|r60|>3) and per-momentum cell coverage reported; by-year/band/momentum on POOL only; MINE/VERIFY purged separately (labelled).
