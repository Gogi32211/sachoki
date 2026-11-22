# ACC_VETO_FWD — sealed forward test, 2026-11-22 (k = 2, α = 0.025 one-sided, side −)

**Why forward.** "ACC zone UP exits are bad" was read four times on 2004-26 (ZONE_ACCUM H4 −1.41 WEAK, 4TYPE −0.42, entry at zone
start −0.45, GC reslice −2.72) — no unseen history left.

- **F1** 🅰 zone-v2 UP exit vs other zone UP exits (cell: year-month × band × ATR-q × $vol-q × zone-length tercile).
- **F2** live Edge-board fire in 🅰 context (inside an ACC zone or ≤ 10 bars after its exit) vs the same code outside it.

🅰 = ACC at Z0: close < EMA200, box lo ≥ 40 % below the 250-bar high, that high ≥ 60 bars earlier (zone_accum_v1 definition).

**Pre-seal first tests (no outcomes, FIRST_TEST.json).** Edge rows in 🅰 context 5.87 % (2-40 % → F2 kept). Lake-bar zones = stitched
zones 100 % on 661,550 zones → data path PASS.

**Events** from 2026-11-23, Analytics-lake daily bars, entry next open, Book60. **Reads:** interim 2027-11-22 (report only),
final 2028-11-20 (verdict). test.py refuses to read outcomes before those dates.

**Bar (final).** CONFIRMED: mean ≤ −0.5, block bound < 0, median < 0, n ≥ 300, ≥ 60 days. WEAK: ≤ −0.19 and day bound < 0. Else NULL.
No Brain change; a CONFIRMED read can only lead to a report-only 🅰 chip with the user's ✅.
