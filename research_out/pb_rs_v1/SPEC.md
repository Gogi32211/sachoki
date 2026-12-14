# PB_RS_V1 — spec (sealed 2026-12-14)

**name.** PB_RS_V1

**sealed.** 2026-12-14

**protocol.** Protocol v3 (market excess decides at +0.19; raw shown); one hypothesis

**question.** The user (MU 2025-07..09 picture, 'ki, daiwye'): does an uptrend PULLBACK-RECLAIM (the PB_EXHAUST_RECLAIM_V1 H1 trigger) add anything on stocks whose sector-relative strength has been held >= 21 days, over RS-held uptrend stocks on the same day without it? Side +.

**data.** Book21 stitched frame 2004-26, ok rows. research_out/pb_rs_v1/features.py (no outcome): ARM PB ∧ RS21 ∧ CLEAN = {'2004-12': 10691, '2013-21': 10911, '2022-26': 5783} (6,150 tickers, 4,580 days); CONTROL CTX ∧ RS21 ∧ CLEAN ∧ not PB = {'2004-12': 1541161, '2013-21': 1699568, '2022-26': 761012}. RS21 from floor_repeat_rs_v1 flags (lake C:rs, sector ETF, RS_AGE_V1 cut 21).

**data_contract.** flags.parquet PASS with one warning: 'clean' is False on the first bars of a chain — by construction (the loop starts at bar 200, so no arm row is affected; every arm row has >= 200 bars). All inputs known at the close of t; entry next open for arm and control (Book21 M). 35 % step guard on t-23..t.

**known_facts_before_sealing.** The PB trigger and the RS21 gate were each read on 2004-26 before (PB_EXHAUST_RECLAIM_V1: H1 VERIFY 2013-20 +0.83 A2, MINE +0.19; RS_AGE_V1 SUPPORTED). Their combination was never read. The MU example itself is NOT in the arm: MU's sector-RS was broken in August 2025 (0 of 21 days RS21); its PB triggers were 2025-07-29 and 2025-08-28.

**windows.** {"MINE": ["2004-01-02", "2012-12-31"], "VERIFY": ["2013-01-02", "2021-12-31"], "HOLDOUT": ["2022-01-03", "2026-10-28"], "purge": "Book21 in_window", "decision": "MINE first test, then MINE ∪ VERIFY pooled (verdict_v3); HOLDOUT descriptive"}

**tests.** {"H1": "x = M2(arm) − mean M2 of control rows in the same day x ATR quintile x price band cell (>= 3); side +", "k": 1, "alpha": 0.05}

**first_test.** MINE mean x >= +0.19, else STOP (VERIFY / HOLDOUT not read).

**bar_number.** 0.19

**bar.** verdict_v3 on MINE ∪ VERIFY: SUPPORTED = mean x >= +0.19 AND block bound (mean block 20 days, one-sided 0.05) > 0 AND >= 200 days AND >= 100 tickers; plus MINE > 0 and VERIFY > 0 and above the placebo p95; a SUPPORTED is reported as FORWARD_CANDIDATE (both parts were read on these years). WEAK = >= +0.095 and day bound > 0. Else NULL. Nothing enters the Brain.

**controls.** the same-cell control mean is built in; PLACEBO x 200: each arm row replaced by a random control row of its own cell → distribution of the contrast with no pullback (mean, sd, p95, p-value).

**descriptive.** ["PB on any RS vs uptrend not PB", "PB on RS-broken stocks vs RS-broken uptrend", "PB0 (no compression) on RS21", "arm and control market excess M, A2", "HOLDOUT 2022-26", "yearly, bands, top-20 tickers removed, 1/99 trim, raw win / mean / median"]

**pre_seal_review.** no new independent agent: features copy the PB_EXHAUST_RECLAIM_V1 trigger verbatim (plus a zero-price guard), RS21 is the reviewed FLOOR_REPEAT_RS_V1 flag, the test is the FLOOR_REPEAT_RS_V1 H2 structure (reviewed) plus a same-cell placebo; rehearsed on noise before the real run.

**seed.** 20261124
