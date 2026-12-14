# CODE_EDGE_A_V1 — 0/3 NULL: Z4, Z2 and T3 do not add to EDGE + row score A ≥ 20

Seal `a17ee4a5a472f65a`. Base set: EDGE fire + A ≥ 20, liquid-500, 302,909 rows (2,086 tickers). Statistic: M (market excess, next open, Book exit) of the code rows minus the rest of
the base set, day + cell effects removed. Candidates were picked from descriptive tables (so a pass would only be a FORWARD_CANDIDATE; the NULLs are decisive).

| | MINE 2004-12 | VERIFY 2013 – 2021-06 | HOLDOUT 2021-07 → (EDGEP) | verdict |
|---|---|---|---|---|
| **Z4** (n 2.1 k / 2.3 k / 1.2 k) | +0.27 (−0.31 … +0.90) | **+0.41 (−0.01 … +0.80)** | −0.22 (−1.37 … +0.97) | NULL — VERIFY CI touches 0, HOLDOUT flips |
| **Z2** (12.2 k / 9.6 k / 5.6 k) | +0.12 | **−0.15** (−0.43 … +0.12) | +0.03 | NULL — first-test STOP |
| **T3** (11.1 k / 9.3 k / 6.4 k) | +0.06 | +0.09 (−0.25 … +0.43) | **−0.46** (−0.91 … −0.01) | NULL — STOP |
| Z4 or Z2 together (descriptive) | +0.15 | −0.03 | −0.02 | — |

- Z4 is the closest: VERIFY +0.41 pp (CI −0.01 … +0.80), 60 % win — but the lift sits in the ≥ $89 band (+0.87) and the 2021-07 → 2026 read is −0.22. It stays a
  curiosity, not a rule; the pick came from the same windows, so a forward read is the only clean test.
- Z2, the main candidate: the descriptive "+0.35 / +0.25" was the base set's own level (+0.24 / +0.09 for the rest) — the code's own addition is ≈ 0 and in VERIFY negative.
- T3: nothing; in the newest window it is clearly worse than the rest (−0.46).
- Raw level of the base set itself in HOLDOUT is high (+1.4 for both arms): the 2022-26 market, not the code.

No live rule changed. The earlier T/Z tables are explained by EDGE + A ≥ 20 (the base) and by sampling noise across 25 codes.
