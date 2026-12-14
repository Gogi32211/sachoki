# CLUSTER_TRIGGER_V1 — 0/2 NULL: after a cluster, the first T4 / Z4 does not show the break direction

Seal `59f558d345466d7e`. After a T9 / T5 cluster the first T4 (green engulf) or Z4 (red engulf) within 10 bars; outcome = first ±2 ATR close from the
trigger bar's close, 20 bars (same barriers for every row). Rows: 229,099 T4 / Z4 bars; triggers T4 1,726 · Z4 2,845 (1,186 tickers, 2,797 days) — power is limited.

| test | P(up) arm vs control (MINE+VERIFY) | difference, pp (95 % CI) | MINE / VERIFY / 2022-26 | verdict |
|---|---|---|---|---|
| **H1** T4 after a cluster (1,066) vs Z4 after a cluster (1,811) | 55.1 vs 56.4 % | **−0.0** (−2.8 … +2.7) | −0.2 / +0.1 / +0.6 | NULL — first-test STOP (needed +5) |
| **H2** T4 after a cluster vs ordinary T4 (44,872) | 55.1 vs 53.9 % | **−0.5** (−2.8 … +1.8) | +0.2 / −1.2 / +1.7 | NULL — STOP |

- The T4 / Z4 pair behaves as the user's rule would not: Z4 after a cluster goes UP 56.4 % (ordinary Z4 55.7 %), T4 after a cluster 55.1 %.
- Ordinary T4 vs ordinary Z4 (the code bars' own gap): −0.3 pp (−0.8 … +0.2) — colour of the engulf bar carries no direction at 2 ATR / 20 bars either.
- Difference-in-differences (T4 minus Z4 after a cluster, relative to ordinary): +0.3 pp. Nothing.
- Money (M, descriptive): T4 after a cluster −0.53 pp vs ordinary T4 (CI −1.3 … +0.2).
- With the inside-bar codes in the cluster (13,392 T4 / 14,586 Z4 triggers, descriptive): T4 vs Z4 −0.3 pp (−1.2 … +0.7), T4 vs ordinary T4 −0.1 pp.
- Price bands and eras scatter around 0 with no repeated sign.

Conclusion: three tests on the same picture (cluster, cluster in a base, cluster + T4 / Z4 trigger) all give the same answer — the cluster and its
engulfing break do not predict the side of the 2-ATR move. No live rule changed.
