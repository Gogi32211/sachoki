# TZ_ARROWS_V2_T1_FWD — sealed 2026-12-02

**Question.** On a T1 bar, does each shown arrow out-perform the same-day T1 bars without that arrow over the next 20 sessions, on data after the seal?

- **Rule frozen:** `rules_frozen.json` + `arrows_frozen.py`.
- **Tests (k = 1):** H1: mean over T1 ↑ bars of [EX − same-day mean EX of T1 bars without an arrow] > 0
- **Verdict read 2029-12-31, ONCE**; interim 2027-12-31 descriptive (`--interim`). Script refuses earlier.
- **Bar:** per arm, on its claimed side: CONFIRMED = side·Δ ≥ +0.19 AND side·block bound (mean block 20 d) > 0 at alpha AND ≥ 100 days AND ≥ 100 tickers. WEAK = side·Δ ≥ +0.095 AND side·day-cluster bound > 0. Else NULL.
- **Seen before the seal (not evidence):** ↑ 2013-21 +0.20/+0.42 (liq +0.00), 2022-26 +1.34/+0.10 (liq +0.35), 11/14 yrs.
