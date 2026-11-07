# SEQ_DSR14_HIST_V1 — sealed 2026-11-07

User 2026-11-07: "ki" to testing the 14 🏆 rules of the 🧬 Robust Seqs tab on years they never saw, then "ki, daamtkice da gaushvi" to the 5-line plan.

**Question.** The tab's 14 rules with DSR ≥ 0.6 were mined on 2021-23 and chosen on 2024-26, so their displayed numbers are partly selected on the test set. 2004-20 was never seen by either step. Do they earn positive A2 there, and do they beat the rules that were mined the same way but failed 2024-26?

**Data.** 20-year engine marks (z_sig, t_sig, l_sig). Tokens are built exactly as in the app: the Z code if present, else −T, then + L. The frozen rule file is `data/seq_rules_v2.frozen.json`. Events join Book21 by (sym, d); 91 % join for both groups.

**Groups.**
- DSR14: a bar that completes one of the 14 rules (13 three-bar, 1 four-bar).
- CTRL: a bar that completes one of 1,395 mined-but-not-verified rules using the same Z/T(+L) vocabulary, and no DSR14 rule.

**Hypotheses (k = 2, α = 0.025 one-sided).**

| | measure | side |
|---|---|---|
| H1 | mean A2 of DSR14 events | + |
| H2 | mean A2(DSR14) − mean A2(CTRL) | + |

**Windows.** MINE 2004-01-02..2012-12-31 and VERIFY 2013-01-02..2020-12-31, purged so that the 60-bar horizon ends inside the window. 2021-26 is not used (mining and selection years).

**First test.** A hypothesis STOPs if its MINE value is below +0.25 pp.

**Bar.**
- H1: verdict_v2 (≥ +0.5, block bound > 0, MINE and VERIFY > 0, ≥ 12/17 years, year share ≤ 0.25, ≥ 200 days, ≥ 100 tickers).
- H2: difference ≥ +0.3, joint block-bootstrap bound > 0, MINE and VERIFY > 0, ≥ 10/17 years.

**Power.** The approximate MDE is 0.7 pp.

**Descriptive.** Each of the 14 rules (BH, no verdicts), the two DSR ≈ 1.0 rules, price bands, mean vs median, years, SPY regime, CTRL by depth.
