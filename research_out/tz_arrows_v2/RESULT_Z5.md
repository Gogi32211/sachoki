# TZ_ARROWS_V2 — Z5 (auto procedure, run_auto.py, unchanged since Z4)

**Verdict: NO Z5 arrows — the procedure stops at selection.**

Selection on 2004-12 (2 645 atom × window tests, day-clustered t, ATR × band matched residual):

| |t| ≥ | real | shuffled | rule (shuffled ≤ 5 % of real, real ≥ 5) |
|---|---|---|---|---|
| 2.5 | 11 | 1 | 9 % → fail |
| 3.0 | 2 | 1 | real < 5 → fail |
| 3.5 | 0 | 0 | — |
| 4.0 | 0 | 0 | — |

Compare: Z6 31 vs 1, Z4 33 vs 1, Z9 34 vs 1, Z2G 82 vs 0. On Z5 no lake mark separates good from bad Z5 bars better than chance.
Descriptive (check_rs.py): RS = 1 vs RS = 0 inside Z5: +0.05 (2004-12) · +0.23 (2013-21) · +0.56 (2022-26); liquid −0.11 / −0.01 / +0.20.
The rule is not relaxed after seeing this (that would be a post-hoc second look).

Files: run_Z5_auto.out, RESULT_Z5_auto.json, check_rs_Z5.out.
