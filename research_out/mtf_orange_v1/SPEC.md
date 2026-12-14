# MTF_ORANGE_V1 — spec (sealed 2026-12-15; the user: "ki, daluqe da gaushvi")

**name.** MTF_ORANGE_V1

**sealed.** 2026-12-15

**protocol.** Protocol v3 (market excess decides at +0.19; raw % shown)

**question.** After MTF_TANGLE_V1 (K0 / SMX NULL), the user: test ORANGE on 20 years; with the plan approved, the four remaining app variants of the user's 1412_SMX / 0912_RGTI scripts — ORANGE, LL, UP, UPUP — on 2004-21 vs same-day matched stocks. Side + for each. UPUPUP left out (2 fires in 5 years).

**data.** Same sources and builder as MTF_TANGLE_V1 (features.py copied, the four masks added verbatim from mtf_ema_scan._masks_vec; the app's daily close p = the day's last 15m close, same raw basis as the EMAs). Episodes (2004-12 / 2013-21 / 2022-26): {"orange_episodes": {"2004-12": 42779, "2013-21": 50532, "2022-26": 20451}, "ll_episodes": {"2004-12": 23745, "2013-21": 28183, "2022-26": 10191}, "up_episodes": {"2004-12": 78775, "2013-21": 96689, "2022-26": 35186}, "upup_episodes": {"2004-12": 6016, "2013-21": 7153, "2022-26": 2810}, "k0_episodes": {"2004-12": 88930, "2013-21": 100784, "2022-26": 41318}}

**data_contract.** As MTF_TANGLE_V1 (EOD snapshots known at the close, raw-basis re-warm after > 35 % bar jumps, no outcome column). Parity with the app's marks 2022-09..2026-10: CVX ORANGE 15/15, LL 4/4, UP 22/22 (+1 of mine), UPUP 0/0; AAPL ORANGE 15/15, LL 2/2, UP 33 of 40 app / 38 mine.

**windows.** {"MINE": ["2004-01-02", "2012-12-31"], "VERIFY": ["2013-01-02", "2021-12-31"], "HOLDOUT": ["2022-01-03", "2026-10-28"], "purge": "Book21 in_window", "decision": "MINE first test per hypothesis, then MINE ∪ VERIFY pooled; HOLDOUT descriptive"}

**tests.** {"H1": "ORANGE", "H2": "LL", "H3": "UP", "H4": "UPUP", "each": "episode vs covered rows not in that state, same day x ATR quintile x price band", "k": 4, "alpha": 0.0125}

**first_test.** per hypothesis: MINE mean x >= +0.19, else STOP.

**bar_number.** 0.19

**bar.** verdict_v3 on MINE ∪ VERIFY at alpha 0.05/4: SUPPORTED = mean >= +0.19 AND block bound > 0 AND >= 200 days AND >= 100 tickers; plus MINE > 0, VERIFY > 0 and above the placebo p95 (200 same-cell draws). WEAK = >= +0.095 and day bound > 0. Else NULL. Consequence agreed with the user before the run: a NULL variant's Edge-board score goes to 50 (ORANGE now 62) with the user's ✅.

**descriptive.** ["raw % after 20 / 60 days per variant and for all covered rows", "Dec-Mar vs rest", "HOLDOUT", "share of each variant's episodes that are also K0 days"]

**pre_seal_review.** no new independent agent: the builder, join and test are MTF_TANGLE_V1's (sealed and run today) with the four masks copied verbatim from the app; parity with the app's marks above; noise rehearsal.

**seed.** 20261124
