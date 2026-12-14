# CODE_LEVEL_CLUSTER_BASE_V1 — 0/2 NULL: in a base the T9 / T5 cluster still says nothing about direction

Seal `246e4477ba40b5de`. CODE_LEVEL_CLUSTER_V1 restricted to BASE rows (25-bar range ≤ 20 % of price, no new 60-bar low in 10 bars; 62.6 % of rows —
a mild filter). Same outcome (first ±2 ATR close from close[t], 20 bars), cells and helpers. Run once 2026-12-14 after a noise rehearsal.

| test | P(up) arm vs control (MINE+VERIFY) | difference, pp (95 % CI) | MINE / VERIFY / 2022-26 | verdict |
|---|---|---|---|---|
| **H1** CORE cluster in a base (3,260 events) vs ordinary base rows | 55.2 vs 54.9 % | **−0.8** (−2.5 … +0.9) | −0.3 / −1.2 / −0.4 | NULL — first-test STOP (needed +5) |
| **H2** in base clusters: rising (1,078) vs falling (1,626) | 55.2 vs 56.3 % | **+2.3** (−0.8 … +5.4) | +2.5 / +2.1 / **−6.3** | NULL — STOP |

- Cluster vs an ordinary T9 / T5 bar in a base: −0.5 pp (−2.0 … +1.0). Money (M): H1 −0.36 pp (−0.82 … +0.09), H2 −0.11.
- H2 is the only number with the same sign in MINE and VERIFY (+2.5, +2.1) and it flips in 2022-26 (−6.3); the CI includes 0 and +5 is far outside it.
- By price band and era H1 scatters around 0 (e.g. +2.1 / −3.1 / −2.6 / +0.8 pp by era).
- Not tested: the zones_v2 definition of "zone". The base filter keeps 65 % of the clusters, so a clean answer for a much tighter base would need a
  much smaller sample (about 1,000-2,000 events).

Conclusion with CODE_LEVEL_CLUSTER_V1: neither anywhere nor in a base does the repetition of T9 / T5 at one price tell which way price leaves. No live rule changed.
