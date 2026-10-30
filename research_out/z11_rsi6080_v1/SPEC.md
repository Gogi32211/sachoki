# Z11_RSI6080_V1 — Z11 in RSI 60-80 as a sell · SEALED 2026-10-30

User 2026-10-30: "modi Z11 RSI 60-80-ze shemowmebac, rogorc gayidvis signali" → plan approved "ki". Committed before any outcome.
This is the mirror of T11_RSI6080_V1 (61e438a, 0/3). Motivation: TZ_RSI_ZONES_V1 found Z11 at RSI 60-80 to be an HH pivot ×1.5-1.7.

Prior evidence, stated before running:
- The 2026-07 short sweep (2021-26, all RSI zones) found raw Z11 short median −3.03 (0-1/6 years).
- This study's question is new: RSI 60-80 only, over 20 years.

**Frame.** Identical to T11_RSI6080_V1:
- Book2 trail_v2 on bars_hist_2026, entry at open t+1.
- A2 = excess vs the matched set (date × price band × ATR quintile).
- Windows: MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26 (descriptive only), with purged in_window.
- TZ code: from the stitched DB (hist ≤ 2021, prod ≥ 2022), shape-checked; U = eligible bars with a usable code.
- RSI = frame rsi_14 of bar t.

**Event.** E = U & code Z11 & 60 ≤ RSI < 80.

**Deciding first test (MINE).** If mean A2[E] − mean A2[U & 60 ≤ RSI < 80] > −0.5 pp → STOP, and H1-H3 are NULL. The claimed side is −1 (sell / avoid buying).

**Hypotheses** (k = 3, one-sided negative, α = 0.05/3). Verdict on MINE ∪ VERIFY:
- H1: A2[E] < 0 → verdict_v2(side = −1), plus MINE and VERIFY both < 0.
- H2: A2[E] − A2[U & Z10 & 60 ≤ RSI < 80] < 0. Z10 is the same candle without the new high.
  - Contrast block bootstrap (upper bound at α).
  - SUPPORTED requires: Δ ≤ −0.5; bound < 0; MINE and VERIFY Δ < 0; ≥ 12/18 years < 0; max year share ≤ 0.25; ≥ 200 days and ≥ 100 tickers per arm.
- H3: A2r[E] < 0 (shape cell as in T11_RSI6080_V1) → verdict_v2(side = −1), plus MINE and VERIFY < 0.

WEAK = mean ≤ −0.3 with the iid-day bound < 0. Else NULL.

**Reported, descriptive only.**
- RSI bands 50-60 / 60-70 / 70-80 / 80+ / < 50; price bands; HOLDOUT.
- Mirrored SHORT trade:
  - sell at open t+1 − 15 bp; hard stop 15 % above entry; trail clip(12 × ATR%, 15-60 %) above the running low (tested before the low is lowered); 60 bars; gap-realistic covers; cover cost 15 bp.
  - Gross of borrow, so it is an upper bound.
  - Reported raw and as excess vs the same matched cells.
- Forward close(t+k) / open(t+1) − 1 for k = 5, 10, 20, raw and cell-excess.
- Clustering: the share of E on days with ≥ 5 such bars.

**What would change my mind:** if H2 ≈ 0, the effect belongs to the RSI zone and not to Z11.

**Consequence:** none automatic. SUPPORTED would mean "do not buy on this bar" (veto); wiring it into the Brain is the user's decision.
