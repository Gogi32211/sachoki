# ZONE_HEAVY_BREAKDOWN_V1 — sealed 2026-11-22 (k = 2, α = 0.025 one-sided, side −)

- **H1** buying the next open after a **heavy** zones_v2 DOWN exit (volume ≥ 2.5 × avg20) minus after a **light** one (< 1×), both
  against all DOWN exits in year × $vol × ATR × band × box-width × zone-type cells; liquid-500 decides.
- **H2** hist Edge fires (edge_hist_v1 + v2, every setup) 0-5 bars after a heavy DOWN exit vs the same setup's other fires (day × band
  × ATR × setup cells), full universe.

**Windows.** MINE 2004-12 seen (−1.16 liquid) → reported; **VERIFY 2013-21 decides**; HOLDOUT 2022-26 descriptive.
**First test.** VERIFY heavy and light ≥ 300 each; H2 dropped if < 2 % of fires follow a heavy breakdown; VERIFY H1 > −0.19 → STOP.
**Bar.** SUPPORTED ≤ −0.5, block bound < 0, median < 0, ≥ 6/9 years negative, ≥ 200 days, ≥ 100 tickers; WEAK ≤ −0.19 and day bound < 0.
No Brain change; SUPPORTED → candidate-audit → veto proposal only with the user's ✅.
