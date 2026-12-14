# EDGE_OP_V1 — STOP at the first test: on 2010-15 high operating profitability was WORSE, not better, inside a setup and day

Seal `b24b7a8c737ad6e4` (k = 1). Question: among Edge fires of the same setup on the same day, do companies in the top tercile of operating profitability
(OperatingIncomeLoss / Assets of the last filed 10-K, point in time) beat the bottom tercile? Origin: the one steady single factor of QUALITY_POOL_V1 (post hoc).

**First test (MINE 2010-15; needed ≥ +0.15 pp and ≥ 4 of 6 years positive): −0.35 pp, 2 of 6 years positive → STOP.**
No VERIFY / HOLDOUT contrast was computed, printed or written; H1 was not read.

| year | 2010 | 2011 | 2012 | 2013 | 2014 | 2015 | 2010-15 |
|---|---|---|---|---|---|---|---|
| TOP − BOT, pp | −0.37 | +1.71 | −1.55 | +0.15 | −1.13 | −0.65 | **−0.35** |

- 39,541 TOP and 34,272 BOT fires. Raw market excess M: TOP +0.45, BOT +0.64.
- The yearly swings of ±1.1 … 1.7 pp are far larger than day-level noise (the noise rehearsal gave ±0.09): the tercile is a firm and sector trait
  (Utilities + Real Estate + Financials are 32 % of BOT fires and 3 % of TOP; Consumer Discretionary 18 % of TOP, 3 % of BOT), so a year's result is mostly which sectors led that year.
- Reading of the STOP: the spec says a STOP is "H1 not tested", because the first test would stop a true +0.15 … +0.20 about half the time. That caveat is about a small
  positive miss; here the estimate has the WRONG sign with 4 of 6 years negative. There is no support for the hypothesis in 2010-15, and the later windows stay unread.
- Consistent with QUALITY_POOL_V1: its rank IC for operating profitability was weakest in 2010-15 (+0.016) and its pool filter was not significant; the factor looked better only in 2016-26,
  i.e. exactly where it was noticed.

Not done, by the seal: VERIFY 2016 → 2021-06, HOLDOUT, the 40 placebo draws, the sector-neutral line. Nothing in the Brain changes.

Method notes: pre-seal review by one independent agent — it recomputed the OP value, filing age and both terciles for all 496,212 fires (match), confirmed point-in-time joins
(minimum filing age 1 day) and that MINE numbers do not depend on later outcomes; four design points were built into the spec before sealing.
