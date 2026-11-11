# XIBLI_TURN_V1 — sealed 2026-11-11 (Protocol v3, k = 2)

User after XIBLI_V1 0/3: maybe the 🔵 HOLD bar only sets a level, and the buy should come on a turn above that level.

- **Level** L = low of the HOLD bar (Pine 261111_GAP_ACC v2). **Turn** = first bar within 20 with close > previous high while no low
  fell > 1 % under L. Entry next open, Book60.
- **H1** turn vs same-day market ≥ +0.19 (2004-21 verdict_v3, MINE / VERIFY / HOLDOUT signs).
- **H2** turn minus the same rule from an ordinary base day used as the level (same cell), Δ ≥ +0.10 with block bound > 0.
- **First test:** MINE M < +0.19 → STOP (final). Counts seen before sealing: 165,839 hold turns, 758,590 base turns.
- Nothing changes in the Brain; SUPPORTED on both → forward seal proposed.
