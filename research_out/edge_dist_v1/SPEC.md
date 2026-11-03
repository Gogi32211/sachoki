# EDGE_DIST_V1 — is an Edge fire on a ⚛ DIST-TR name worse? (sealed 2026-11-03, k = 2, side −: veto)

**Origin, post-hoc.** In the SEQ_V4U_V1 audit on 2021-26, an Edge fire with DIST-TR on the previous bar did −5.6 / −7.1 pp
worse than other Edge fires, and 16-33 % of those events were ended series (pinned acquisition targets or delistings).
2004-21 has not been looked at for this question. That makes it the test.

**DIST-TR** (`features.py`): EMA50 > EMA200 and ATR14 < 0.70 × EMA50(ATR14), on the stitched chain, with a 200-bar warm-up.
This is the same rule as bar_physics (UTAD not excluded). Parity with the app's stored key on 2021-26: Jaccard 0.74.

**Edge fires.** The 76 1D setups from EDGE_HIST_V1, 2004-01..2021-09, taken as unique (series, day) fire-days.

**Outcome.** Book21 A2, the same as every v2.1 study. Ended series are KEPT with a last-quote exit, because a veto has to
pay for exactly that risk.

- **H1:** x = A2 of the arm − the mean A2 of the same date's Edge fire-days without DIST-TR on the previous bar.
- **H2:** x = A2 of every eligible bar with DIST-TR on the previous bar. This asks whether it is the state itself.

**Windows.** MINE 2004-2012, VERIFY 2013-2021-09, purged.

**First test.** MINE mean x > −0.25 → STOP.

**Bar.** `verdict_v2`, side −1, α = 0.025.
- SUPPORTED: ≤ −0.5, block bound < 0, both windows negative, ≥ 12/18 years negative, max year share ≤ 0.25, ≥ 200 days,
  ≥ 100 tickers.
- WEAK: ≤ −0.3 and a day bound < 0.

**Descriptive.**
- Median vs mean, and the ended-series share.
- The arm without ended series, which separates mechanism from veto value.
- Bands and ATR%.
- The same-bar variant.
- HOLDOUT 2021-26 on v4 `uf_edge_any`. This is the window where the idea was found.
