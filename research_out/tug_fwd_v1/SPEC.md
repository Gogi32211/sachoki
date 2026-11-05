# TUG_FWD_V1 — forward read of AR_001 H1 (sealed 2026-11-05)

**Question.** After the seal, do stocks in the day's TOP decile of TUG (20-day overnight minus intraday log return) under-perform the rest of the eligible universe over the Book 60-bar trade?

**Origin.** AR_001: MINE 2004-12 Δ −0.36 (p 0.015, 5/9 y) PASS; VERIFY 2013-21 Δ −0.49 (p_block 0.009 > α_j 0.005, 7/9 y, max year share 0.367 > 0.35, without top-20 tickers −0.37, 1/99-trimmed −1.07, median arm −4.6 vs base −1.4) = NULL by the harness bar. User 2026-11-05: seal a forward test of exactly this definition.

**Definition.** AR_001's sealed `features.py` byte for byte (sha256 `6e6920f67a2fffc6`), arm `H1_TUG_TOP`; the only change is the input file: the nightly lake bars (backend/analytics paths.BARS, same schema and chains as the stitched frame) — the ONLY change, so new days exist.
Outcome: lake A_book60 = Book trade (next-open entry, −15 % stop, 12×ATR% trail, 60 bars, costs) minus the date × price band × ATR-quintile cell mean (frozen cuts); matured rows only. Contrast: Δ = mean A(arm) − mean A(eligible ∖ arm), day sums; one-sided stationary block bootstrap (mean block 20 days, 5,000 draws), claimed side −1.

**Windows.** FORWARD 2026-11-06 .. 2028-11-03 (halves at 2027-11-06). Interim (numbers only) on or after 2028-02-07; final read on or after 2029-02-05.

**Bar.** CONFIRMED = Δ ≤ −0.25 pp AND block p ≤ 0.10 AND both 12-month halves < 0 AND ≥ 400 days; WEAK = Δ < 0 AND both halves < 0; REFUTED = Δ ≥ +0.25; else NULL. Interim (first 12 months) = numbers only.

**Power.** VERIFY pooled t ≈ 2.4 over 9 years implies an expected t ≈ 1.1 over 2 years (power at p ≤ 0.10 ≈ 30 %), but the effect is year-dependent: the pre-seal DRY code check on 2016-17 (VERIFY years, already seen) gave Δ −0.66, p 0.003 on the same lake unit, while 2015 and 2020 were positive. A NULL is a plausible outcome even if the effect is real; the 2022-26 vault (≈ 4.8 years) stays closed unless the user opens it.

**Dry check.** 2016-01-04..2017-12-29 (seen years): 501 days, n_arm 128,487, Δ −0.656 pp, median arm −4.11 vs −0.61, p 0.003, bands −0.68 / −0.57 / −0.96 — reproduces AR_001 VERIFY 2016-17 on the lake unit (code check, no verdict)

**If confirmed.** no live change; brain-proposal may then propose a TUG-top veto in its own sealed study, with the user's ✅

usage: `backend/.venv/bin/python research_out/tug_fwd_v1/read.py <seal16> [--interim]`
