# EARN_E1_STATE_V1 — E1 × STATE_ENGINE_V1 interaction family · SEALED 2026-10-29

Instantiates research_out/earn_stage0_v1/INTERACTION_FAMILY_PREREG.json (registered 2026-10-28, amended 2026-10-29) for the edge E1.
It was approved by the user 2026-10-29 ("ki, gaushvi E1-ze interaction testi") and committed before any state × outcome number is computed.

**Edge set.**
- k_total = 16: E1 only.
- E3a passed its sealed rule but failed the magnitude audit (drop top-20 → +0.13, HOLDOUT −0.74). The user chose E1 only, so E3a gets no interaction test.
- This choice was made on E3a's own audit, not on any interaction result.

**Events.**
- The E1 events of EARN_E123_V1: HIGH timing, AR ≥ 2.95 ATR (the MINE p90 cut), entry at open R+1, Book2 A2 at bar R.
- The verdict sample is MINE ∪ VERIFY 2013-2023, purged, exactly as in RESULT.json (n = 5,196).
- HOLDOUT 2024-26 is descriptive.

**State.**
- STATE_ENGINE_V1 is frozen (sha in FREEZE.json, re-checked at run time; a mismatch → STOP).
- It is scored on the studio bars of the event's own DB: hist DB ≤ 2021, prod DB ≥ 2022, rows deduplicated per ticker-day.
- PRE = bar R−1 and REACTION = bar R. The engine reads p−3 .. p only. POST-1 is not used.
- Events whose four bars p−3 .. p are not all present get no state; the missing count is reported.

**Contrasts (per state time × 2 = 16).** The cuts are frozen on the MINE events of E1 before any outcome.

| | dimension | on | off |
|---|---|---|---|
| D1 | LL-likeness | LL_given_low in the top tercile | in the bottom tercile |
| D2 | stress | HIGH | not HIGH |
| D3a | regime | OVERSOLD | NEUTRAL |
| D3b | regime | STRONG + OVERBOUGHT | NEUTRAL |
| D4 | participation | VERY HIGH + HIGH | NORMAL + LOW |
| D5 | volatility | EXPANDED | not |
| D6 | reclaim | ACTIVE | NONE |
| D7 | trend damage | HIGH | LOW |

**Estimand.** mean A2(on) − mean A2(off).

**Inference.**
- Two-sided. Each side's bound is at α = 0.05 / 32.
- Stationary block bootstrap (mean block 20) over the union calendar of event days, with both arms resampled together.

**Verdict.** SUPPORTED requires all of the following; anything else is exploratory:
- |Δ| ≥ 0.5 pp, with the block bound beyond 0 on the observed side;
- the MINE sign is the same;
- ≥ 8 of 11 years have the same sign;
- ≥ 200 event days and ≥ 100 tickers in EACH arm;
- no year > 25 % of the summed yearly Δ.

**Forbidden.**
- Fingerprint or cell mining.
- Changing definitions or cuts after outcomes.
- Using POST-1 as a filter.

**Consequence.** A SUPPORTED dimension is a conditioner candidate for E1. Wiring it into Brain or UI is the user's decision.
