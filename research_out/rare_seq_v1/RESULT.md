# RARE_SEQ_V1 — 0/3 NULL (all three STOPPED at the first test)

Seal `bdc79f68aac27412` · Protocol v2.1 · Book21 · 21.4 M token rows joined.

| Family | rare pool cells | basket (MINE win ≥ 70 %) | MINE win (in-sample) | VERIFY win | VERIFY base | placebo p95 | VERIFY A2 | VERIFY median R2 | HOLDOUT win (base 43.6 %) | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| F1 TZ+L ×3 | 31,856 | 232 cells / 6,205 VERIFY events | 73.1 % | **50.9 %** | 49.6 % | 51.3 % | +0.07 | +0.26 | 44.7 % | NULL (STOP) |
| F2 + line5 | 36,392 | 396 / 9,869 | 73.3 % | **50.4 %** | 49.6 % | 50.2 % | +0.23 | +0.11 | 43.2 % | NULL (STOP: < base + 3 pp) |
| F3 + RSI bins | 16,256 | 210 / 4,964 | 73.6 % | **48.9 %** | 49.6 % | 51.0 % | −0.45 | −0.31 | 43.8 % | NULL (STOP) |

- The 73 % in-sample win of rare high-win cells falls to the base (49-51 %) in the next 9 years and in 2022-26: pure regression to the mean.
- Cells keeping ≥ 60 % VERIFY win (≥ 10 events): F1 20 % vs 10 % of the rare pool, F2 18 vs 12, F3 18 vs 15 — a faint persistence worth ~+1 pp of win, no A2.
- No FREQUENT cell (MINE n ≥ 300) reaches a 60 % Book win at all.
- Deviation found after the run: DuckDB identifiers are case-insensitive, so in features.py `f1` (middle bar's line5) resolved to the
  `F1` key column — F2/F3 keys carry line5 of bars t-2 and t only (plus a redundant copy of F1). Deterministic, outcome-free,
  slightly coarser cells; F1 is unaffected. Not re-run (the selection effect, not the key detail, is what failed).
