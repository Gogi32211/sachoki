# CLUSTER_TRIGGER_V1 — spec (sealed 2026-12-14; plan approved by the user "ki")

User: after a T9 / T5 cluster the FIRST T4 = break upward, the first Z4 = break downward.
Rows: EVAL rows with a T4 or Z4 bar (229,099). Trigger: a CORE-cluster event within the previous 10 bars and no T4 / Z4 in between. Census (2004-12 / 2013-21 / 2022-26):
T4 after a cluster 718 / 690 / 318, Z4 after a cluster 1112 / 1233 / 501
(1,186 tickers, 2,797 days — small: power is limited and the report will say so). ALL-set (with inside bars) triggers ~8,525 T4 / 9,770 Z4 in 2013-21 — descriptive.
Contract: PASS, no warning. Trigger logic brute-force checked (0 mismatches).

**Caveat fixed in advance.** T4 is always a green bar and Z4 always red, so colour = code. H1 (T4c vs Z4c) therefore contains the code bars' own gap in P(up);
that gap (ordinary T4 vs ordinary Z4) and the difference-in-differences are reported. H2 (T4c vs ordinary T4) is the test of what the cluster adds.
Outcome: barriers ±2 ATR around close[t1] for every row (the lesson of CODE_LEVEL_CLUSTER_V1's review).
Tests (k=2, α=0.025): first test MINE diff < +0.05 → STOP; SUPPORTED pooled ≥ +0.05, block bound > 0, MINE > 0, VERIFY > 0, ≥ 200 days, ≥ 100 tickers; WEAK ≥ +0.025 and day bound > 0.
