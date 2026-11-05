# REGIME_EXPO_V1 — sealed 2026-11-05

**Question.** Does using fewer slots in a bad market regime (trimming the excess) give a better Edge account — Sharpe and
drawdown, 2008 included — than always 10 slots? And is it the timing, not just holding less?

**Rules (k = 3), signal on the close of t−1, acting on the open of t.**
R1 trend: SPY < EMA200 → 5 slots. R2 vol-target: slots = 10 × clip(16 % / SPY 20-day vol, 0.3, 1). R3 breadth: share of
stocks above EMA50 in its lower tercile (frozen 2004-12) → 5 slots.

**Account.** book_equal: a slot is always 10 % of booked equity (fewer slots = more cash), one per ticker, sector ≤ 40 %,
random daily order, Book exit; excess positions sold at the open in random order. 30 historical Edge setups.

**Controls.** BASE = always 10 slots, 50 paired runs (10 seeds × 5 offsets). Placebo = each rule's calendar circularly
shifted 10 times (same share of reduced days, random timing).

**Bar.** First test: MINE Sharpe better in < 25/50 → STOP. BETTER = in MINE 2004-12 and VERIFY 2013-21: Sharpe better
in ≥ 40/50, median maxDD better by ≥ 5 pp, Sharpe gain above the placebo 90th percentile. 2022-26 prod, descriptive.

**If better.** A proposal for the user's ✅. Nothing changes before.
