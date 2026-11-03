# RARE_SEQ_V1B — 0/3 NULL (all STOPPED at the first test) — corrected keys, same answer as V1

Seal `4dd1e2bb7f1184c3` · bug-fix replication of RARE_SEQ_V1 (all three line5 tokens now in F2/F3 keys; F1 unchanged).

| Family | rare pool | basket | MINE win (in-sample) | VERIFY win | base | placebo p95 | VERIFY A2 | median R2 | HOLDOUT win (base 43.6) | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| F1 TZ+L ×3 | 31,856 | 232 | 73.1 % | 50.9 % | 49.6 % | 51.3 % | +0.07 | +0.26 | 44.7 % | NULL (STOP) |
| F2 + line5 ×3 | 31,625 | 355 | 73.5 % | 50.2 % | 49.6 % | 50.2 % | +0.11 | +0.06 | 44.0 % | NULL (STOP: < base + 3) |
| F3 + RSI bins | 13,428 | 163 | 73.5 % | 49.9 % | 49.6 % | 51.2 % | −0.13 | −0.01 | 41.8 % | NULL (STOP) |

V1 (buggy F2/F3) gave 50.4 % / 48.9 %; the correction moves nothing. Cells that keep ≥ 60 % VERIFY win: 19-20 % vs 12-15 % of the pool.
