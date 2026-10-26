# 20-year re-test plan (2026-10-26, user: "rac ki rame signali davbloket … sheizleba bevri ragaca sxva kutxit gamochndes")

Every rule we hold was found on ONE regime (2021-26, survivor-only universe). The 2004-2021 history (20-year 1D DB,
1H/15m feature DBs, grouped-daily ETFs, survivorship-free) is independent data for all of them. Each phase = one sealed
family with its own multiplicity correction; nothing in the Brain changes before the user decides on the results.

## Done
- EDGE_HIST_V1 — 76 Edge setups + Dec-Mar season veto (veto NOT supported; 0 HOLDS / 18 WEAK / 56 FAILS)
- LAWS_20Y_V1 — season / price zone / ATR exit / dip-vs-strength (0/4 at their thresholds)
- REGIME_TIMING_V2 — SPY-trend switch (FAIL on 2017-21; separation +2.0 on 2004-16 in LAWS_20Y L4)
- running: EDGE_HIST_V2 — the 31 intraday-dependent setups

## Phase 1 — Brain gates (they change live trades) — testable on 2004-2021
| gate | input | testable |
|---|---|---|
| gate_season_decmar | month | ✅ done (not supported) |
| gate_sub200 (bear-rally veto) | 1D EMAs | ✅ |
| gate_vol_adjacency (vol-extreme / bias-dn veto) | 1D | ✅ |
| gate_no_vol_event / gate_vspike | 15m volume | ✅ after intraday DB |
| gate_h1dr | 1H RSI/CCI | ✅ after intraday DB |
| gate_mtf (MTF echo) | 4H/1H signals | ⚠ needs 4H (derivable from 15m) |
| gate_earnings (post-report window) | report dates | ✅ 2009+ from financial statements filing_date |
| gate_t1nb · gate_hurst_rough · gate_conso_compression · gate_adx_trend | 1D | ✅ |
| gate_rs · gate_sector_lag | sector ETFs | ✅ |
| gate_macro_vix | VIXY | ⚠ 2011+ only |
| gate_evidence (ev_n ≤ 1 veto) | evidence axes | ✅ if every axis is 1D/1H/15m (check evidence_build) |
| gate_wk_evidence · gate_wk_repeat | weekly from 1D | ✅ (resample) |
| gate_pinned | 1D | ✅ |
| gate_gex | options | ❌ no history (forward seal only) |

## Phase 2 — scores and laws used for ranking / sizing
BUY score, V4, RANK_V1, LSG/LS v2, BOTTOM_EVIDENCE ladder, Fibonacci price zone (shape), ATR×12 exit (done: +0.16, 13/18),
key-level gate, Z-absorb/confluence laws, temperament segments.

## Phase 3 — closed NULLs worth a second look (selected, not all — multiplicity)
Only ideas with a mechanism that could be regime-dependent: RSI-zone / dip-vs-strength family (done), bottom-ID family
(TURN, ACC_EPISODE), P-signal, VSA patterns, short side, pump analogs. Bar-code sequences stay closed (6 tests, no
regime-dependence seen). Not testable before 2021: options/GEX, news, short volume, intraday 1m.

## Rules
Seal each phase before any outcome; ATR-matched control; day-clustered bounds; ≥ 12 of 18 years; report MINE / VERIFY /
HIST side by side; survivor vs delisted split as a descriptive column (the production DB is survivor-only).
