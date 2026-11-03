# SEQLAB_AUDIT_V1 — descriptive (not sealed), 2026-11-03

Question (user): the Seq Lab table shows L-code sequences at 80-87 % win — real?
1. `swing→pivot` horizon outside swing mode = lookahead (outcome exists only on pivot bars; win % = share of pivot LOWS).
   lsig top-15 87 % → entry 3 bars after the pivot, 10 d: win 49.5 % vs base 48.1 %, below all confirmed lows (+1.33 vs +0.95).
   UI now shows a ⚠️ banner for that combination.
2. Leak-free horizons (+1/3/5/10 d, close-to-close, raw win %): pick top 1 % on 2021-07..2023-12, read 2024-26 vs 2,000 random picks.

| mode | bars | top A → B win lift (10 d) | placebo p95 | rank IC (win) |
|---|---|---|---|---|
| lsig | 5 (the screenshot) | +8.8 → −0.2 | +1.2 | 0.15 |
| lsig | 4 | +6.6 → +1.3 | +0.9 | 0.27 |
| lsig | 3 | +4.9 → +2.5 | +1.6 | 0.41 |
| signal | 4 | +12.9 → +4.3 | +1.5 | 0.24 (1/3/5 d: ≈ placebo) |
| vol | 5 | +8.7 → +2.4 | +2.2 | 0.36 |
| color | 4 | +7.6 → +13.3 | +5.2 | 0.77 |

- 4-5-bar L / signal / vol sequences: the 2021-23 winners fall to placebo in 2024-26 — the table's top is selection noise.
- What replicates is generic: bar colour / flat ('-' = zero-range illiquid bars) and down-close codes (L5 = low volume + down
  close) = short-term reversal + volatility, raw close-to-close, no date or ATR matching. With the Book exit and a
  date × band × ATR control the same families were NULL on 20 y (SEQ_TARGET_MINE_V1, SEQ_HIST_V1 0/244 keys, SEQ_LONG_V1).
- combo mode: no sequence has n ≥ 250 in both halves.
No sealed test proposed — the family is closed.
