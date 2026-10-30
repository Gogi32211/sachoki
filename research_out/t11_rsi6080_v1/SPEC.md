# T11_RSI6080_V1 — T11 in RSI 60-80 as a buy · SEALED 2026-10-30

User 2026-10-30: "ki, gegma dawere T11 RSI 60-80-ze" → plan approved "ki, daamtkice da daiwye". Committed before any outcome.
Motivation (descriptive, TZ_RSI_ZONES_V1, 12460ee): at RSI 60-80 a T11 bar is a 3-3 HL pivot ×2.2-3.1 vs all bars of the zone. Whether that pays is untested.

**Frame.** Book2 (protocol_v2/book2.py) on bars_hist_2026.parquet (2004-01-02..2026-10-28), trail_v2 exit, entry at open t+1 + 15 bp. A2 = excess vs the matched opportunity set (date × price band × ATR quintile).
Windows (purged in_window): MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26 (descriptive only).

**Codes.** TZ code of bar t from the stitched DB (hist DB ≤ 2021, production DB ≥ 2022), joined on (ticker, date).
- A code is used only if the DB candle has the same shape as the frame candle: |c/o − c/o| < 1e-3 and |h/l − h/l| < 1e-3. This is scale-invariant, so split adjustments are allowed.
- U = Book2-eligible bars with a usable code. Every arm and control is drawn from U, and coverage is reported.
- RSI = the frame's rsi_14 of bar t, known at the close of t.

**Event.** E = U & code T11 & 60 ≤ RSI < 80.

**Deciding first test (MINE).** If mean A2[E] − mean A2[U & 60 ≤ RSI < 80] < +0.5 pp → STOP, and H1-H3 are NULL. The test is one-sided long. A negative result is reported, but it is not a veto; a veto would need its own seal.

**Hypotheses** (k = 3, one-sided long, α = 0.05/3). Verdict on MINE ∪ VERIFY:
- H1: A2[E] > 0 → verdict_v2. It additionally requires the MINE mean and the VERIFY mean both > 0.
- H2: A2[E] − A2[U & T10 & 60 ≤ RSI < 80] > 0. T10 is the same candle without the new low.
  - Contrast block bootstrap over event days, mean block 20.
  - SUPPORTED requires: Δ ≥ 0.5; bound > 0; MINE and VERIFY Δ > 0; ≥ 12/18 years > 0; max year share ≤ 0.25; ≥ 200 days and ≥ 100 tickers per arm.
- H3: A2r[E] > 0 → verdict_v2, plus MINE and VERIFY both > 0.
  - A2r = A2 minus the mean A2 of its shape cell, computed over U within each window.
  - Shape cell = CLV tercile (cuts frozen on MINE U) × gap class (< −0.5 % / ±0.5 % / > +0.5 %) × volume-ratio class (< 0.8 / 0.8-1.5 / > 1.5, vs the previous avg_vol_20d).

WEAK = mean ≥ 0.3 with the iid-day bound > 0. Else NULL.

**Reported, descriptive only.**
- RSI bands 50-60 / 60-70 / 70-80 / 80+: E-type A2 and A2r. A plateau is expected over 60-80.
- Price bands $8-21 / $21-89 / ≥ $89.
- HOLDOUT.
- E with the previous bar Z11 (the old Z11→T11 sequence) vs E without it.
- T11 count per day and the share of E on days with ≥ 5 T11@60-80.
- Raw R2 (the trade return).

**What would change my mind:** if H2 ≈ 0, any lift belongs to the RSI zone and not to T11.

**Consequence:** none automatic. A Brain, gate or display change is the user's decision.
