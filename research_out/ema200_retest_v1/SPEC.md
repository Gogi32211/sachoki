# EMA200_RETEST_V1 — spec (sealed 2026-12-15; the user: "ki, daluqe da gaushvi")

**name.** EMA200_RETEST_V1

**sealed.** 2026-12-15

**protocol.** Protocol v3 (market excess decides at +0.19; raw % shown)

**question.** The user (OKLO / CVX charts): in an uptrend whose structure is intact, the first day price comes down to EMA200 (V2) — does it beat other uptrend stocks when EMA200 is rising (H1), and does the EMA200 slope separate good V2 days from bad ones (H2)? Side +.

**data.** Book21 stitched frame 2004-26, ok rows; research_out/ema200_retest_v1/features.py (no outcome). V2F = V2 with no V2 day in t-10..t-1; V2 / UP from bar 250 of a chain. H1 arm {'2004-12': 21151, '2013-21': 25841, '2022-26': 13745} (6,767 tickers); H2 control (fresh V2, EMA200 not rising) {'2004-12': 4931, '2013-21': 7574, '2022-26': 2461}.

**data_contract.** flags.parquet PASS with one warning: 'clean' False on the first 200 bars of a chain by construction (no arm row there). All inputs known at the close of t (the day's low included); entry next open for arm and control. Thresholds were read off OKLO prices only.

**windows.** {"MINE": ["2004-01-02", "2012-12-31"], "VERIFY": ["2013-01-02", "2021-12-31"], "HOLDOUT": ["2022-01-03", "2026-10-28"], "purge": "Book21 in_window", "decision": "MINE first test, then MINE ∪ VERIFY pooled; HOLDOUT descriptive"}

**tests.** {"H1": "V2F ∧ UP vs CTX ∧ UP not V2 (rising-EMA200 uptrend not at EMA200), same day x ATR quintile x price band", "H2": "V2F ∧ UP vs V2F ∧ not UP, same year x ATR quintile x price band", "k": 2, "alpha": 0.025}

**first_test.** per hypothesis: MINE mean x >= +0.19, else STOP for that hypothesis.

**bar_number.** 0.19

**bar.** verdict_v3 on MINE ∪ VERIFY at alpha 0.025: SUPPORTED = mean >= +0.19 AND block bound > 0 AND >= 200 days AND >= 100 tickers; plus MINE > 0, VERIFY > 0 and above the placebo p95 (200 same-cell draws). WEAK = >= +0.095 and day bound > 0. Else NULL. A SUPPORTED goes to a forward read before any Brain or Superchart use (user's ✅).

**descriptive.** ["raw % after 20 / 60 days from the next open (up share, median, mean) for V2 rising, V2 flat / falling and the uptrend control", "RS21 inside V2 ∧ UP", "EMA50 slope inside V2 ∧ UP", "V2 of any slope vs uptrend", "HOLDOUT"]

**pre_seal_review.** one independent agent read features.py / test.py / spec before sealing (no real outcome). Fixed: (1) 'first day' re-fired after a one-bar gap (75 % of the H2 control were repeat touches) → V2F = no V2 day in t-10..t-1; (2) the H1 control had no slope filter → CTX ∧ UP ∧ not V2; (3) EMA200 seed weight → V2 / UP only from bar 250; (4) a NaN first test now STOPs; (5) DRY no longer computes real fixed-horizon returns. Verified: 20-bar slope inside the chain, V2 uses bar-t data only, cell swap per hypothesis and reset, no VERIFY / HOLDOUT in the first test, rawfwd horizon inside the chain, hashes.

**seed.** 20261124
