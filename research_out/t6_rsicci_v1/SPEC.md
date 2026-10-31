# T6_RSICCI_V1 — T*→T6 by joint RSI × CCI zone · SEALED 2026-10-31

User 2026-10-31: "t5-t6 da t9-t6 da saertod yvela T*-T6 mida analizi rsi da cci mixedvit, orive rom iyos" → 5-line plan → "ki, daamtkice da daiwye". Committed before any outcome.

**Frame.** Protocol v2.1 Book21 (stitched frame, ended series kept), 2004-01-02..2026-10-28, trail_v2 exit, entry open t+1 + 15 bp. A2 = excess vs the matched opportunity set (date × price band × ATR quintile).
Windows (purged in_window): MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26 (descriptive, read once).

**Codes.** t_sig / z_sig of each bar from the stitched DB (hist ≤ 2021, prod ≥ 2022) joined with Book21.rows_of("sym") and the shape check (|c/o| and |h/l| within 1e-3). prev code = code of the previous frame row of the same chain.
**RSI** = frame rsi_14 (Wilder 14, same formula as the app). **CCI** = the app's CCI(20) (studio/enricher.py: tp=(h+l+c)/3, tp_sma = SMA20(tp), md = SMA20(|tp − tp_sma|), cci = (tp − tp_sma)/(0.015·md)), computed per chain on the frame; usable from the 20th bar of the chain. Both known at the close of t.
U = Book21-eligible bars with a code, finite A2, RSI and CCI.

**Events.** E_all = U & code T6 & prev code T* (any T) · E5 = prev T5 · E9 = prev T9. (Descriptive census note: T6 by definition follows a bull bar, so E_all ≈ every T6.)
**Grid.** RSI R1 < 40 · R2 40-50 · R3 50-60 · R4 60-70 · R5 ≥ 70 × CCI C1 < −100 · C2 −100..0 · C3 0..100 · C4 ≥ 100 (20 cells).

**Deciding first test (MINE, E_all).** Over cells with n ≥ 300: if max cell A2 − min cell A2 < 0.5 pp → STOP, all hypotheses NULL.

**Hypotheses** (k = 3, one-sided long, α = 0.05/3). For each event family i ∈ {all, T5, T9}: the cell* with the highest MINE A2 among cells with MINE n ≥ 300 (all) / ≥ 100 (T5, T9) is selected on MINE only. Then on VERIFY only (selection is in-sample on MINE, so MINE is not reused):
- H_i: A2[E_i & cell*] on VERIFY. SUPPORTED = mean ≥ 0.5 · block bound (stationary bootstrap over event days, mean block 20, α) > 0 · ≥ 6/9 years > 0 · max year share ≤ 0.25 · ≥ 100 days · ≥ 100 tickers · AND the cell adds over the zone: A2[E_i & cell*] − A2[U & cell*] > 0 on VERIFY (point).
- WEAK = mean ≥ 0.3 and the iid-day bound > 0. Else NULL.

**Controls / descriptive (no verdicts).**
- Zone: U & cell (every bar in the same RSI × CCI cell) — does T6 add anything over the zone?
- Each alone vs both: E_i & RSI band of cell* only, E_i & CCI band of cell* only, vs E_i & cell* (does CCI add over RSI and vice versa).
- Full 20-cell grid per family per window (n, A2, zone A2, median R2), worst cell per family (a veto would need its own seal).
- Price bands $5-21 / $21-89 / ≥ $89 (Book band) for cell*.
- HOLDOUT for cell* and grid.

**What would change my mind:** if the selected cell's VERIFY lift is ≈ the zone's own lift, RSI/CCI is the effect and T*→T6 is decoration; if both-vs-alone shows no gain, CCI is redundant with RSI.
**Consequence:** none automatic; any chip / filter is the user's decision.
