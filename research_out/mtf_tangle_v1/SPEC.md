# MTF_TANGLE_V1 — spec (sealed 2026-12-15; the user: "ki, daluqe da gaushvi")

**name.** MTF_TANGLE_V1

**sealed.** 2026-12-15

**protocol.** Protocol v3 (market excess decides at +0.19; raw % shown)

**question.** The user's two Pine scripts (1412_SMX, 0912_RGTI), whose idea is to catch turns where EMAs on 15m / 1H / 4H are tangled. Their app ports K0 and SMX were only ever measured on 2021-26. Do they beat same-day matched stocks on 2004-21 (H1 K0, H2 SMX), and does a numeric 'tangle' version with EMA 34 / 89 (H3, one combination chosen on 2004-12 from a fixed grid of 27) do better? Side +.

**data.** 20-year intraday stores (hist_{15m,1h,4h}.duckdb 2003-09..2021-12, key = series id) and massive/bars_from_1m (2022-01.., key = symbol); EOD snapshots per TF (features.py), joined to the Book21 frame (join.py; hist on series id, prod on symbol). Coverage of ok rows ~91-93 % in 2005-19, 78-83 % in 2020-21; 2022 is mostly warm-up (14 %).

**data_contract.** Snapshots are the last TF bar of each session day (known at the daily close); EMAs adjust=False; warm = >= 400 4H / 1,400 1H / 5,200 15m bars since the key's first bar or the last raw-basis seam (> 35 % bar jump: the intraday stores are unadjusted). Parity with the app's mtf_ema_scan marks on 2022-09..2026-10: CVX K0 36/37, SMX 8/8; AAPL K0 26/30, SMX 9/10; NVDA K0 9/20, SMX 1/4 (all my days are app days; I miss days after splits by the re-warm rule and early in the prod store). No outcome column; 0 duplicate (key, d).

**features.** {"K0": "mtf_ema_scan._masks_vec verbatim", "SMX": "SMXc (features.py) ∧ daily RSI14 > 33 (Book21 frame)", "spread_tf": "(max − min of EMA 9/20/34/50/89/200) / ATR14 of the TF", "order_tf": "share of the 15 EMA pairs with the shorter above the longer"}

**grid.** {"definition": "g_a_b_c = a4_a ∧ b1_b ∧ c15_c; a4_k: order_4h <= 0.2 ∧ spread_4h <= {2,3,4}; b1_k: e9_1h > e20_1h ∧ order_1h >= {0.2,0.4,0.6}; c15_a = K0's 15m part, c15_b = SMX's 15m part, c15_c = spread_15m <= 1.5 ∧ close_15m > max(e9_15m, e20_15m)", "min_events": 2000, "selection": "MINE only: among combos with >= 2,000 MINE episodes and a positive mean x in both 2004-08 and 2009-12, the highest MINE mean x is frozen; none eligible → H3 STOP. All 27 MINE numbers are written; VERIFY of the other 26 only after the freeze (descriptive)."}

**episodes.** first day of a state with no day of the same state in the previous 5 bars of the chain; K0 {'2004-12': 88930, '2013-21': 100784, '2022-26': 41318}, SMXc {'2004-12': 29040, '2013-21': 31981, '2022-26': 14094} (2004-12 / 2013-21 / 2022-26)

**windows.** {"MINE": ["2004-01-02", "2012-12-31"], "VERIFY": ["2013-01-02", "2021-12-31"], "HOLDOUT": ["2022-01-03", "2026-10-28"], "purge": "Book21 in_window", "decision": "MINE first test per hypothesis, then MINE ∪ VERIFY pooled; HOLDOUT descriptive (the variants were designed on 2021-26)"}

**tests.** {"H1": "K0 episode vs covered rows not in K0, same day x ATR quintile x price band", "H2": "SMX episode vs covered rows not in SMXc, same cell", "H3": "frozen grid combo episode vs covered rows not in it, same cell", "k": 3, "alpha": 0.0167}

**first_test.** per hypothesis: MINE mean x >= +0.19, else STOP.

**bar_number.** 0.19

**bar.** verdict_v3 on MINE ∪ VERIFY at alpha 0.05/3: SUPPORTED = mean >= +0.19 AND block bound > 0 AND >= 200 days AND >= 100 tickers; plus MINE > 0, VERIFY > 0 and above the placebo p95 (200 same-cell draws). WEAK = >= +0.095 and day bound > 0. Else NULL. SUPPORTED → forward read and Pine v2 / app change only with the user's ✅.

**descriptive.** ["raw % after 20 / 60 days for K0, SMX and all covered rows", "K0 in Dec-Mar vs the rest (the app note says the family dies Dec-Mar)", "HOLDOUT K0 / SMX", "all 27 grid combos on VERIFY after the freeze"]

**pre_seal_review.** no new independent agent (late-night run, one study): the K0 / SMX masks are copied verbatim from the app; the test is the EMA200_RETEST_V1 structure reviewed today; the new parts (snapshots, join, grid selection) were checked by the app-parity numbers above and a noise rehearsal.

**seed.** 20261124
