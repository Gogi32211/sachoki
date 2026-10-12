# RGTI_ARCHETYPE_V1 — "every heuristic green, every veto red": how often does it run? · 2026-10-12

**Origin.** RGTI 2025-09-12 (+14 % gap day on VB volume, then +130 % in a month). On that bar no edge family fired, CONF was in the veto band and PV_MULTI said VETO_CANDIDATE, while FINAL_BULL 69 / SWEET_SPOT / ROCKET / turbo 69 were all "actionable".

**Archetype (fixed before counting; all fields known at the close).**
- A = FINAL_BULL ≥ 60 AND profile = SWEET_SPOT AND ROCKET.
- B = volume bucket VB AND CONF ≤ −17 (MINE-fitted `conf_mine`, the version validated out of sample).
- Universe: close ≥ $5, hav rows; 2021-2026; outcome = book60 xbook and the share of days whose max close within 60 bars is ≥ +50 % / ≥ +100 % over the next open.
- RGTI 2025-09-12 is confirmed inside A&B.

| group | days | % of days | xbook pp (95 % CI) | ≥ +50 % in 60 bars | ≥ +100 % | years xbook > 0 |
|---|---:|---:|---|---:|---:|---|
| **A&B (RGTI type)** | 3,133 | 0.11 % | **−1.27** (−2.30..−0.35) | 6.8 % | 2.0 % | **0 / 6** |
| A only | 1,914 | 0.07 % | +0.27 (−0.78..1.36) | 5.8 % | 1.1 % | 2 / 6 |
| B only | 44,400 | 1.6 % | −1.43 (−1.78..−1.06) | 9.8 % | 3.4 % | 1 / 6 |
| neither | 2.72 M | 98.2 % | +0.02 | 5.3 % | 1.05 % | 5 / 6 |

A&B by price: < $8 +12.9 pp (22.8 % big moves); $8-21 −3.4 pp (8.9 % big moves vs a 9.0 % band base); $21-89 −1.7 pp; $89+ −2.0 pp.

**Reading.**
- The RGTI-type day is a lottery ticket: it doubles the chance of a +100 % run (2.0 % vs 1.05 %) and loses on average, in every one of six years. In RGTI's own $8-21 band it does not even raise the big-move rate (8.9 % vs 9.0 %).
- The heuristic layer (A) alone is flat; the veto layer (B) is what the book already says — VB chasing costs about −1.4 pp.
- The validated book was right to pass on 2025-09-12 *as a rule*; the single outcome was the tail.

**Data note.** `conf_oos/scored.parquet.conf_srv` is 0.0 on 88 % of rows (80k rows have conf_srv = 0 while conf_mine ≤ −17); it is not the served CONF and must not be used as one. `conf_mine` is the usable column.
