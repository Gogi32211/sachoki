# RTB_EXT_FWD_V1 — sealed 2026-11-05 (forward)

**Question.** Are RTB-Base fires (`EDGEP:RTB🟡`) that sit far above their EMA50 (`P:e50` in quintiles 3-5) worse than the
same day's other RTB-Base fires (quintiles 1-2)?

**Origin.** 🔍 recent layer 2017-26 (in-sample): EMA50 q5 −7.1 (8/10 years), q4 −5.7, q3 −3.9. q5 alone is 0.3 % of fires,
so the test pools q3-q5 over 12 months (user's choice).

**Forward.** Fires 2026-11-06 → 2027-11-05. Read on or after **2028-02-07**, once.

**Bar.** CONFIRMED: paired day difference ≤ −1.0 pp, block-bootstrap upper bound < 0 (α 0.05), ≥ 40 paired days, J0 < 0.
WEAK: < 0 with day-cluster upper bound < 0. Else NULL. First test: difference ≥ 0 → STOP.

**If confirmed.** A proposal goes to the user (×0.5 or veto for RTB-Base with e50 ≥ q3). Nothing changes before that.
