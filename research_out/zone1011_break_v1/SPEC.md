# ZONE1011_BREAK_V1 — breakout of the zone built by Z10 / Z11 / T10 / T11 bars · SEALED 2026-10-30

User 2026-10-30: "warmoidgine am 10,11 signalebis barebi warmoqmnian zonas, romlis gargvevis Semdeg romelime mxares xdeba Sesabamisad zrda an kleba … es 11, 10 signalebi ragaca mxriv flat situacia aris droebitti tan shekumshuli". Plan approved "ki". Committed before any outcome.

Prior:
- Breakouts have been null in our history (Zanger, V3-A, base breakouts −0.22).
- What worked was buying the floor of compression (🧊 Coil-Floor) and the reclaimed shakeout (Wyckoff Spring).
- SEQ14_ZT1011_V1 showed that windows dense in these codes pull pivots toward the middle (range).

**Frame.** Book2 (bars_hist_2026, 2004-01-02..2026-10-28).
- TZ codes from the stitched DB (hist ≤ 2021, prod ≥ 2022), joined on (ticker, date) with the shape check; a bar without a usable code counts as not-Q.
- Q = {Z10, Z11, T10, T11}. All price logic runs on the frame series of each ticker.

**Zone.**
- Event t = onset of n4 ≥ 3: Q bars in rows t−13..t, false at t−1, and no earlier event of the ticker within 14 rows. At an onset, t is itself a Q bar.
- Span = from the first Q bar in the window to t. Zone top = max high over the span, bottom = min low over the span, H = top − bottom.
- H_atr = H / (atr_14 at t).

**Breakout.** The first bar b in t+1..t+20 that closes above top (UP) or below bottom (DOWN). If there is none, there is no breakout (the share is reported).
- Entry at the open of b+1 (Book2 at signal bar b). Bar b must be Book2-eligible.
- Windows by bar b (purged in_window): MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26 (descriptive only).

**Follow-through (FT).** Over bars b+1..b+20, stop-first; when both levels are touched on the same bar it counts as failure; a time-out counts as not-FT.
- UP success = high ≥ top + H before low ≤ bottom.
- DOWN success = low ≤ bottom − H before high ≥ top.

**Control.**
- Bars with n4 ≤ 1 in their own 14-row window, from a 5 % random sample (seed 20261030) with ≥ 14 prior rows.
- Each control bar gets a span length L drawn at random from the event span lengths; its "zone" is the high / low range of rows t−L+1..t.
- The same breakout and FT rules apply.
- Control FT rate per (window, direction, H_atr quintile), with quintile cuts from MINE events.
- x_FT = 100 × (FT_event − control rate of its cell).

**Deciding first test (MINE).** STOP, with all four NULL, if all of the following hold:
- |mean x_FT| < 3 pp for both UP and DOWN;
- mean A2 of UP < 0.5;
- mean A2 of DOWN > −0.5.

**Hypotheses** (k = 4, one-sided, α = 0.05/4; MINE ∪ VERIFY):
- H1: x_FT(UP) > 0.
- H2: x_FT(DOWN) > 0. SUPPORTED for H1 and H2 requires all of:
  - mean ≥ 3 pp;
  - stationary block bootstrap bound (block 20, event days) > 0;
  - MINE and VERIFY > 0;
  - ≥ 12/18 years > 0;
  - ≥ 200 days and ≥ 100 tickers.
- H3: A2(UP) > 0 → verdict_v2(side +1), plus MINE and VERIFY > 0.
- H4: A2(DOWN) < 0 → verdict_v2(side −1), plus MINE and VERIFY < 0.

**Reported, descriptive only.**
- The share of events with UP / DOWN / no breakout.
- The false-breakout share (a close back inside the zone within 5 bars after b).
- Spring: after a DOWN break, the first close back above bottom within 5 bars → A2 at that reclaim bar, events vs control.
- Bands: H_atr quintiles; RSI zone at t (< 30 / 30-50 / 50-70 / ≥ 70); breakout-bar volume ratio (volume / previous avg_vol_20d < 1 / 1-2 / ≥ 2); price bands; control A2 of UP / DOWN breakouts; HOLDOUT; 2026 examples.
- The 💥15m colours are NOT included in this run (a separate join; deferred).

**What would change my mind:** event FT ≈ control FT in each H bucket → the 10/11 zone is just a range like any other.

**Consequence:** none automatic; display or Brain changes are the user's decision.
