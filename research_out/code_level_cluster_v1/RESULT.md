# CODE_LEVEL_CLUSTER_V1 — 0/3 NULL: a T9 / T5 cluster at one price does not tell which way price leaves

Seal `6146ad2b2520ec02` · liquid-500 · 2,788,545 rows 2004-26 · run once 2026-12-14 (93 s) after a noise rehearsal. Outcome: the first close
±2 ATR from close[t] within 20 bars (the same barriers for every row; ~79 % of rows resolve in every arm).

| test | P(up) arm vs control, MINE+VERIFY | difference, pp (95 % CI) | MINE / VERIFY / 2022-26 | verdict |
|---|---|---|---|---|
| **H1** T9/T5 cluster (7,630 events) vs ordinary rows | 55.0 vs 54.6 % | **−0.5** (−1.8 … +0.9) | +0.9 / −1.7 / +0.3 | NULL — first-test STOP (needed +5) |
| **H2** inside clusters: rising (n 1,568) vs falling (n 2,381) | 54.3 vs 56.1 % | **+1.2** (−1.4 … +3.6) | +2.0 / +0.4 / −4.0 | NULL — STOP |
| **H3** clusters that need the inside-bar codes (45,160) vs ordinary rows | 54.8 vs 54.6 % | **−0.3** (−0.7 … +0.1) | −0.6 / −0.1 / +0.2 | NULL — STOP |

- Cluster vs an ordinary single T9 / T5 bar (descriptive): −0.4 pp (−1.7 … +0.8) — the cluster adds nothing to the code bar.
- Money (M, descriptive): H1 −0.11 pp (−0.60 … +0.39); H2 −0.16; H3 −0.11 (−0.25 … +0.03). Nothing.
- Splits (price band, era) scatter around zero with no repeated sign (e.g. H1 by era +2.1 / −0.3 / −3.4 / +0.5 pp).
- Rows: clusters are rare — CORE 0.27 % of rows, T9/T5 only 7,630 over 3,392 days and 1,389 tickers.

## Pre-seal review mattered
The first draft put the barriers around the cluster's mean close. The reviewer showed that gives a cluster row a mechanical offset
d = (close[t] − m)/ATR: P(up) ≈ (2 + d)/4, and "rising" forces d > 0 — H2 would have passed on arithmetic alone (the real offsets
are +0.20 ATR for rising and −0.27 for falling). Barriers now sit at close[t] for every row. The cell also holds a 10-bar range/ATR
bucket (a cluster is a tight-range row).

Reading: the user's picture is real as a description (NFLX, AMD), and the same clusters sit before moves in both directions; the
direction is not in the cluster, in its slope, or in which inside bars join it. No live rule changed.
