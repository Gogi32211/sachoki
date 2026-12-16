# DELTA_SIG_V1 — sealed spec (Protocol v3, k = 2, α 0.025)

**Question.** Do the app's candle-delta signals earn the points the live scores give them? H1 d_absorb_bull (ULTRA +15, V4 +5, TURBO +6), H2 d_spring (TURBO +6, its #1). Booster side (+).

**Data.** backend/delta_engine.compute_delta default parameters (imb 3, stack 3, abs_vol 1.5×avg20, body<30 %, surge 1.5×, blast 5×, div_len 3) per Book21 chain on the stitched split-adjusted 1D frame; first 20 bars of a chain blank. Universe liquid-500 EVAL rows (up_combo_mine_v1/data/rows.parquet): 2,788,545 rows, 3017 syms, 2004-01-02..2026-10-02. Fire rate absorb_bull 1.326 % (36,973), spring 0.339 % (9,452).

**Measurement.** Book21 market excess, entry next open. Control = same universe, signal off. Cell = day × Book21 price band × ATR quintile × r60 tercile; ≥ 2 control rows.

**Windows.** MINE 2004-01-02..2012-12-31 · VERIFY 2013-01-02..2021-12-31 · HOLDOUT 2022-01-03..2026-10-02 (descriptive; TURBO weights tuned on 2021-26).

**First test** (each on its own): MINE x < +0.19 → STOP. **Bar.** SUPPORTED = VERIFY x ≥ 0.19 & MINE > 0 & block bound > 0 & VERIFY > placebo p95 (200 within-day label shuffles). WEAK = ≥ 0.10 & day bound > 0. Else NULL.

**Descriptive.** other 6 TURBO bull signals (strong, div, cd, surge, blast, vd_div) side +, absorb_bear / upthrust side −; family bounds at α/8 (0.025/4 one-sided); HOLDOUT 2022-26 (TURBO weights tuned on 2021-26); years, bands ($21-89 = band 1), median; plain 5/20/60 %, 10-bar ±1 ATR; real 1m delta share + residual z on fire days.

**Origin / prior.** user 2026-12-16 after RESID_DELTA_V1 (0/2) showed the candle delta reproduces only ~half of real 1m delta. Prior unsealed: ULTRA v3 audit (6 y) d_absorb earned points only in $21-89; m1 spike map: d_absorb_bull as veto −0.8..−1.3 in a BYY context. No sealed delta study in LEDGER.

**Known weakness.** spring ⊂ absorb_bull (H1/H2 overlap). Frame volume/OHLC are split-adjusted stitched bars; the app computes on its own DB bars — same formula. Cells are fine (4 dims); a few arm rows lose their cell (reported via counts). Signals fire repeatedly on consecutive days (no cooldown, as the app uses them); block bootstrap handles dependence.

**Review.** independent review 2026-12-16: no blocker. Parity with the app DB (sp500 2026-01..10, 48,641 rows): absorb_bull 99.97 %, spring 99.99 % agreement; compute_delta on DB bars reproduces stored d_absorb_bull 100 %. Applied: arm rows without a control cell counted per window; plain-% comparison groups not_absorb_bull and not_spring. Descriptive signals carry no placebo check; family bound = α 0.05/8. Stitched chains treat rename gaps as adjacent bars (as the app).
