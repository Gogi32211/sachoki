# COLOR_EDGE_V2 — do the current 15m colours strengthen the edge book? · 2026-10-12 · spec `75ae79fa1be8f24d`

**Population.** 724,807 edge-book fires (73 families) with a colour-evaluable 15m day and an xbook. Colour share of fires: 🟦 0.9 % · 🩵 2.4 % · 🟪 6.1 % · 🟨 3.0 % · any 10.6 %.
**Metric.** xbook of coloured fires minus uncoloured fires within the same family (family-stratified, day-clustered CI).

## Primary — pooled over the book (k=5, 99.5 % CI), VERIFY 2024-01..2026-07 read once

| flag | nA | diff pp | CI | 2024 / 25 / 26 | $21-89 | verdict |
|---|---:|---:|---|---|---:|---|
| 🟦 | 3,711 | −0.71 | −2.68..1.33 | −0.4 / +0.3 / −2.9 | −1.10 | NULL |
| **🩵** | 10,315 | **−1.04** | **−2.02..−0.08** | −0.1 / −1.5 / −1.7 | −1.25 | **PASS (negative)** |
| 🟪 | 23,861 | −0.15 | −0.77..0.49 | +0.6 / −0.2 / −1.1 | −0.46 | NULL |
| 🟨 | 10,042 | +1.60 | 0.05..3.30 | +2.9 / +2.5 / −1.3 | +0.44 | FAIL (2026 negative) |
| any | 40,762 | +0.22 | −0.39..0.80 | +1.0 / +0.4 / −1.2 | −0.25 | NULL |

## Search — family × flag (MINE 2021-23 only): 50 cells with ≥ 200 coloured fires, 21 eligible, top-10 frozen (`COLOR_EDGE_V2_selected.json`, sha 48053c1a). VERIFY (k=10): **0 / 10**. Every mined cell regressed toward zero or flipped (e.g. QZ-Capit × 🟨 MINE −1.9 → VERIFY +1.5; G3→G3 × 🟨 −2.0 → +2.8).

## Verdict
- No colour makes an edge fire better. The book's edges do not need the 15m colours.
- The one pass is a small **negative**: a fire that lands on a 🩵 bar does about 1 pp worse than the same family's fires without it — every VERIFY year and in $21-89, but the CI only just excludes 0 and 2024 is ≈ 0. By the book's own rule, negatives are veto/caution context, never a signal.
- Prior results stand: COLOR_X (old colours) NULL, TURN_SIG_MINE_V1 0/20, TURN_USE_V1 gate 3/3 NULL.
- **Nothing built**; a 🩵 caution mark on edge chips is proposed to the user, not added.
