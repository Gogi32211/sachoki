# TZ_ARROWS_V2_Z9_FWD — sealed 2026-12-02

**Question.** On a Z9 bar, does the ↑ arrow (score ≥ +2 of 24 frozen families) beat the same-day Z9 bars without an arrow over the next 20 sessions, on data after the seal?

- **Rule frozen:** `rules_frozen.json` (Z9 only) + `arrows_frozen.py` (= backend/tz_arrows.py at seal).
- **H1 (k = 1, α 0.05 one-sided):** mean of [EX − same-day mean EX of no-arrow Z9 bars] over ↑ bars > 0. EX = r20 (open t+1 → close t+20) − same-day mean of all eligible bars.
- **Window:** Z9 bars ≥ 2026-12-02 with a matured outcome. **Verdict read 2029-12-31, ONCE**; interim 2027-12-31 descriptive only (`--interim`). The script refuses earlier.
- **First test:** ≥ 300 days and ≥ 100 tickers, else UNDERPOWERED.
- **Bar:** CONFIRMED = Δ ≥ +0.19 and block bound > 0 · WEAK = Δ ≥ +0.095 and day-cluster bound > 0 · else NULL.
- **Seen before the seal (not evidence):** 2013-21 +0.28 / +0.30 med (liquid +0.33, 7/9 yrs), 2022-26 +0.95 / +0.79 (liquid +0.78, 4/5; 2025-26 carry it). ~85 % of ↑ bars RS-intact; adds inside RS = 1 (post-hoc CHECK_RS).
