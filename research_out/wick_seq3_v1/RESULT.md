# WICK_SEQ3_V1 — 0/2 STOP (seal fdb37b25b82a082c)

| arm | MINE A2 | VERIFY A2 | HOLDOUT A2 | MINE+VERIFY | MINE PC | VERIFY PC | years | block bound | verdict |
|---|---|---|---|---|---|---|---|---|---|
| H1 WP↑→WP↓→WP↑ (+) | +0.09 | +0.03 | +0.06 | +0.06 | +0.13 | +0.06 | 12/18 | −0.11 | STOP |
| H2 WP↓→WP↑→WP↓ (−) | +0.08 | +0.09 | +0.04 | +0.09 | +0.08 | +0.09 | 6/18 (wrong side) | +0.25 | STOP |

PC = A2 − same-date mean of single WP↑ (H1) / WP↓ (H2) bars that are not the sequence. 20-bar cooldown; 46k events each, ~6.9k tickers.
Sequences: 156k each on the full frame (0.6 % of bars); single WP↑ / WP↓ 2.3 M each.

- Both directions land at the same +0.06..+0.09: the alternating-wick churn, not its direction — and the mirror (claimed veto)
  is on the wrong side. Both far below the +0.25 first-test bar.
- Descriptive: inside contexts the sequence does not help: rev MINE +0.29 / PC −0.05, VERIFY +0.08 / PC +0.17, HOLDOUT −0.18 / −0.57;
  flat −0.07 / −0.25 / −0.50; retest −0.49 / −0.32 / −0.62 (PC −0.09 / −0.60 / −0.42 — worse than a single WP↑ at a retest).
- up5 ≥ 3 (three or more WP↑ in 5 bars) −0.22 / −0.16; ↑↓↑ then WC↑ next bar −0.10 / −0.08 (HOLDOUT +0.41, one era).
