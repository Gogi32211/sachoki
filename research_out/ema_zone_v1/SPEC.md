# EMA_ZONE_V1 — spec (sealed 2026-12-14; the user: "daluqe da gaushvi")

**name.** EMA_ZONE_V1

**sealed.** 2026-12-14

**protocol.** Protocol v3 (market excess decides at +0.19; raw shown)

**question.** The user (MU 2025-07..09): in a strong uptrend, the EMA arrangement EMA50 >= 1.5 ATR above EMA200, EMA20 > EMA50, EMA9 within 0.7 ATR of EMA20, close between EMA50 and EMA20 — does its first day beat other uptrend stocks (H1), and does an Edge fire on that day add to it (H2)? Side +.

**data.** Book21 stitched frame 2004-26, ok rows; research_out/ema_zone_v1/features.py (no outcome). H1 arm {'2004-12': 121715, '2013-21': 161289, '2022-26': 63993} (7,844 tickers), control {'2004-12': 2240784, '2013-21': 2897803, '2022-26': 1241577}; H2 arm {'2004-12': 21019, '2013-21': 25776, '2022-26': 10070}, control {'2004-12': 198616, '2013-21': 269172, '2022-26': 111642}.

**data_contract.** flags.parquet PASS with one warning: 'clean' False on the first 200 bars of a chain by construction (no arm row there). Inputs known at the close of t; entry next open for arm and control. Zone thresholds were read off MU's prices only (no outcome looked at). The zone flickers: first days are 2.4 % of rows (re-entries counted as new first days, as approved).

**windows.** {"MINE": ["2004-01-02", "2012-12-31"], "VERIFY": ["2013-01-02", "2021-12-31"], "HOLDOUT": ["2022-01-03", "2026-10-28"], "purge": "Book21 in_window", "decision": "MINE first test, then MINE ∪ VERIFY pooled; HOLDOUT descriptive"}

**tests.** {"H1": "ZFIRST vs CTX not ZONE, same day x ATR quintile x price band cell", "H2": "ZFIRST ∧ EDGE vs ZONE ∧ not EDGE, same cell", "k": 2, "alpha": 0.025}

**first_test.** per hypothesis: MINE mean x >= +0.19, else STOP for that hypothesis.

**bar_number.** 0.19

**bar.** verdict_v3 on MINE ∪ VERIFY at alpha 0.025: SUPPORTED = mean >= +0.19 AND block bound > 0 AND >= 200 days AND >= 100 tickers; plus MINE > 0, VERIFY > 0 and above the placebo p95 (200 same-cell draws). WEAK = >= +0.095 and day bound > 0. Else NULL. A SUPPORTED goes to a forward read before any Brain use.

**descriptive.** ["first-day and uptrend market excess", "any zone day vs uptrend", "Edge fires outside the zone vs uptrend non-Edge", "yearly, bands, top-20 removed, trim, raw"]

**pre_seal_review.** no new independent agent: EMAs / guard / Edge mapping copied from reviewed code (pb_exhaust, code_edge_a_v1), the test is the PB_RS_V1 structure; rehearsed on noise before the real run.

**seed.** 20261124
