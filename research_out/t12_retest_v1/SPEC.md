# T12_RETEST_V1 — T12 alone + old T11/T12 findings on 20 years · SEALED 2026-10-30

User 2026-10-30: "esenic gavtestot da aseve 1 da 2 c" (retest the old T12/T11 findings + T12 itself) → plan approved "ki". Committed before any outcome.

The old findings were mined on 2021-26 with the pre-Protocol-v2 path-sim, so 2004-20 is out of sample for them. Descriptive T12_DESC_V1 (c4a1215): T12 is a bottom-type bar (LL ×2 at RSI < 40, HL ×2-4 at 40-80).

**Frame.** Book2 trail_v2 on bars_hist_2026, 2004-01-02..2026-10-28; signal bar t, entry at the open of t+1; A2 = excess vs the matched opportunity set.
- Fields from the stitched DB (hist ≤ 2021, prod ≥ 2022), joined on (ticker, date) with the shape check (c/o, h/l within 1e-3): TZ code, l_sig, bar_line5. RSI = frame rsi_14.
- Consecutive rows = consecutive frame rows of the same ticker.
- Windows (purged in_window on t): MINE 2004-01-02..2012-12-31 · VERIFY 2013-01-02..2021-12-31 · HOLDOUT 2022-01-03..2026-10-28 (descriptive only).
- The signal bar must be Book2-eligible with finite A2. Duplicate signal bars are counted once per hypothesis.

**Hypotheses** (k = 7, one-sided long, α = 0.05/7):
- **R1 oversold-reversal family.** Anchor row i: code ∈ {Z11, Z3, Z1G, Z5} and 30 ≤ RSI ≤ 45. Row i+1: code ∈ {T3, T5}. Row i+2: code ∈ {T11, T12}. The signal bar is i+2. Claim: A2 > 0.
- **R2.** R1 with l_sig = L5 on the signal bar. Claim: A2 > 0 (the old "+4.40").
- **R3.** Code T12, l_sig L46, bar_line5 containing both "PS" and "R2L", 30 ≤ RSI ≤ 45. Claim: A2 > 0.
- **R4.** As R3 with code T11.
- **R5 T12·L46 zone breakout.**
  - Zone = [low, high] of a T12 bar with l_sig L46. The first close outside the zone within the next 20 rows: if it is above high, that bar is the signal bar b. A close below low first, or none, means no event.
  - Control: the same rule applied to every 20th eligible bar with a code that is not T12·L46 (deterministic: row index mod 20 = 0).
  - Claim: A2(events) − A2(control) > 0.
- **S1.** Every T12 bar. Claim: A2 > 0.
- **S2.** A2(T12) − A2(T5). Claim > 0.

**Deciding first test (MINE).** If every one of the seven MINE statistics (the mean A2 for R1-R4 and S1, the difference for R5 and S2) is < 0.5 → STOP, and all are NULL.

**Verdict on MINE ∪ VERIFY.**
- R1-R4 and S1: verdict_v2 (side +1), plus MINE and VERIFY both > 0.
- R5 and S2: a contrast stationary block bootstrap over event days (mean block 20). SUPPORTED requires all of:
  - Δ ≥ 0.5;
  - bound > 0;
  - MINE and VERIFY Δ both > 0;
  - ≥ 12/18 years > 0;
  - max year share ≤ 0.25;
  - ≥ 200 days and ≥ 100 tickers per arm.
- WEAK = ≥ 0.3 with the iid-day bound > 0. Else NULL.

**Reported, descriptive only.**
- n per window for each recipe.
- HOLDOUT.
- Price bands.
- S1 by RSI zone, by l_sig (L46 / L25 / L5) and by the top bar_line5 values.
- R1 by entry code (T11 vs T12) and by entry L.
- R5: the share of zones broken down first.

**Consequence:** none automatic. Old live features (the Edge-board family section, the scanner's entry-L scoring) are flagged for the user's decision only.
