# HOLD_HORIZON_V1 — sealed 2026-11-11 (Protocol v3, k = 2)

User: why always 60 days? The Brain's exit = 15 % hard stop + ATR×12 trail + a **60-bar time stop**; the time stop was never tested.
- Same edge-book entries (edge_hist_v1 fires, 76 setups, 2004-21, one per ticker-day), same stop and trail; only the time stop changes.
- **H1** 120 bars vs 60 · **H2** 250 bars vs 60: paired per-trade market excess Δ ≥ +0.19 with block bound > 0, MINE and VERIFY > 0,
  AND excess per 60 slot-days not lower (otherwise LONGER_BUT_SLOWER — more per trade, less per slot, no account gain).
- Market excess under each rule = R_T − same-day mean of every eligible bar under the same rule. No 2022-26 fires → no HOLDOUT.
- First test: MINE Δ < +0.19 → STOP. Nothing changes in the Brain; SUPPORTED → policy proposal for the user's ✅.
