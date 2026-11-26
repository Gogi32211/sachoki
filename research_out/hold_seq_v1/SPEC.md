# HOLD_SEQ_V1 — 🔵 HOLD × Edge in sequence (sealed 2026-11-26, k = 2)

User: link the GAP_ACC blue balls to our other signals — not the same bar, in sequence.

- **H1 HOLD → Edge.** Edge fire on a live GAP_ACC base bar (age ≥ 7, no HOLD on that bar). Arm = a HOLD of the same base on the
  1-20 bars before. Control = the same setup firing in a live base with no prior HOLD, cell setup × year × price band × ATR q ×
  base-age bin. One Δ per ticker-day (mean over its setups).
- **H2 Edge → HOLD.** HOLD bar (no Edge on that bar). Arm = any 20-y Edge fire (edge_hist v1 ∪ v2) on the 1-20 bars before.
  Control = HOLDs without, cell year × band × ATR q × age bin.
- M = Book60 minus same-day market (Protocol v3). MINE 2004-12, VERIFY 2013-21; HOLDOUT 2022-26 descriptive.
- **First test (per H):** MINE Δ < +0.25 → STOP.
- **SUPPORTED:** 2004-21 Δ ≥ +0.19, block bound α 0.025 > 0, MINE and VERIFY > 0, ≥ 12/18 years, ≥ 200 days, ≥ 100 tickers.
  WEAK: Δ > 0 with day bound > 0. Else NULL.
- Honesty: XIBLI 0/12 before; the H2 direction was seen descriptively in XIBLI_V1 (+0.31 near a named fire vs −0.39 away).
- Nothing live changes; SUPPORTED → forward seal proposal.
