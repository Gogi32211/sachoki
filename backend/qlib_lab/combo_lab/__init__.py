"""
qlib_lab/combo_lab — systematic combo discovery with walk-forward + multiple-
testing discipline. Output: a combo_catalog with statistically supported setups,
best entry/exit per setup, ready for AI Journal to use as anchored evidence.

Phases:
  1. enumerate.py — singles / pairs / triples of validated predicates (+ context
     slices: RSI/mcap/phase) → one DuckDB conditional-aggregate pass.
  2. backtest.py  — walk-forward: train (2021-2024) → OOS (2025-2026). Honest
     baseline + Bonferroni correction. Pass if OOS confirms train edge.
  3. exits.py     — for each passing combo, grid-search ATR-stop/target/time-stop
     on train, validate on OOS, store best in combo_catalog.

⚠️ 2026-10-23 AUDIT — the catalogs are UNVERIFIED (user: hide the 'passed' label and stop feeding them downstream):
  1. enumerate_greedy grows and ranks the beam by the OOS edge at every depth, and its pass rule lets a combo
     with a NEGATIVE train edge through (te <= 0) — OOS is used for selection, so it is not out of sample
     (4 of the top 8 passed h=10 combos of 2026-10-23 have train edge < 0).
  2. p-values are a trade-level binomial on rows that are not independent (same-day clusters) and are
     double-counted across universes (top combo: 197 'OOS trades' = 131 distinct ticker-days).
  3. HH-'passed' combos lose money on their own optimised exits (realized win ~30 %, avg −2.3 %).
  4. vol_10x combos peak on the Russell reconstitution day (last Friday of June: 2021-06-25, 2023-06-23,
     2024-06-28, 2025-06-27) — index-rebalance volume, not market behaviour.
  While COMBO_LAB_TRUSTED is False: the API labels 'passed' rows 'unverified', the AI journal does not load
  passed / rejected combos, and prebreak_v4 adds no combo bonus. Fix plan: select on train only, read OOS once,
  dedupe ticker-days, day-clustered stats + a best-day share cap, Russell-day exclusion — then rebuild.
"""
COMBO_LAB_TRUSTED = False
