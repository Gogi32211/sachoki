# TZ_ARROWS_V2_Z9DN_FWD — sealed 2026-12-02

**Question.** On a Z9 bar, does each shown arrow out-perform the same-day Z9 bars without that arrow over the next 20 sessions, on data after the seal?

- **Rule frozen:** `rules_frozen.json` + `arrows_frozen.py`.
- **Tests (k = 1):** H1: mean over Z9 ↓ bars of [EX − same-day mean EX of Z9 bars without an arrow] < 0
- **Verdict read 2029-12-31, ONCE**; interim 2027-12-31 descriptive (`--interim`). Script refuses earlier.
- **Bar:** per arm, on its claimed side: CONFIRMED = side·Δ ≥ +0.19 AND side·block bound (mean block 20 d) > 0 at alpha AND ≥ 100 days AND ≥ 100 tickers. WEAK = side·Δ ≥ +0.095 AND side·day-cluster bound > 0. Else NULL.
- **Seen before the seal (not evidence):** ↓ 2013-21 -0.21/-0.24 (liq -0.63), 2022-26 -0.40/-0.31 (liq -0.32), 10/14 yrs.
