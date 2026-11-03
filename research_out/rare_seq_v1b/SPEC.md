# RARE_SEQ_V1B — sealed 2026-11-03 (Protocol v2.1) — bug-fix replication of RARE_SEQ_V1

Identical design to `research_out/rare_seq_v1/SPEC.md` (rare 3-bar cells, MINE n 20-299, MINE Book win ≥ 70 % basket,
VERIFY 2013-21 vs n-stratified placebo + base + 3 pp, k = 3, same bar and seed).

**Fix:** in V1, DuckDB's case-insensitive names made `f1` (line5 of bar t-1) resolve to the key `F1`, so F2/F3 lacked the
middle bar's line5. V1B renames all intermediate columns and asserts three line5 tokens per F2/F3 key.
F1 keys are unchanged (result known from V1). The V1 outcome was seen before this seal — replication, not a new hypothesis.
