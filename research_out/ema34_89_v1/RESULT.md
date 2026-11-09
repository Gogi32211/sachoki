# EMA34_89_V1 — 2/4 SUPPORTED (H2 band dip, H3 EMA89 reclaim) · seal 3baa448be061bbfe

| | n 2004-21 | raw mean / median | M MINE | M VERIFY | M HOLDOUT | M 2004-21 | block bound | vs ret60 trend control (MINE / VERIFY / HOLDOUT) | years | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1 golden cross (+) | 54,171 | +1.21 / +0.14 | −0.29 | −0.08 | +0.18 | −0.17 | −0.50 | −0.27 / −0.34 / +0.05 | 8/18 | NULL (STOP) |
| H2 dip into 34-89 band (+) | 350,980 | +1.40 / +0.24 | +0.26 | +0.48 | +0.44 | +0.38 | +0.15 | +0.34 / +0.42 / +0.40 | 13/18 | **SUPPORTED** |
| H3 EMA89 touch-and-reclaim (+) | 241,014 | +1.24 / +0.10 | +0.27 | +0.45 | +0.40 | +0.37 | +0.14 | +0.23 / +0.40 / +0.29 | 14/18 | **SUPPORTED** |
| H4 death cross (veto −) | 54,175 | +0.81 / −0.76 | +0.02 | +0.15 | +0.40 | +0.09 | +0.36 | +0.04 / +0.38 / +0.39 (wrong side) | 6/18 | NULL (STOP) |
| H2 days 2-5 (descr) | 385,500 | +1.48 / +0.13 | +0.36 | +0.44 | +0.53 | +0.40 | +0.13 | +0.49 / +0.39 / +0.54 | 13/18 | — |

All eligible: M ≈ 0; raw median MINE −0.78 / VERIFY −0.02 / HOLDOUT −3.19.

Caveats (must travel with the result):
- **Day-weighted MINE is ≈ 0:** day-mean M MINE −0.06 (H2) / −0.06 (H3), VERIFY +0.46 / +0.41, HOLDOUT +0.21 / +0.27.
  In 2004-12 the edge sits on mass days (many names dip into the band together) — the known mass-fire-day pattern.
- Same-cell placebo: arm +0.39 vs placebo p99 +0.06 (H2) → not the cell. Top-20 removed +0.37. A2 +0.35 / +0.31.
- Bands: <21 +1.0, 21-89 +0.38, ≥89 −0.69 (≥89 negative for every arm = frame band effect, but H2 ≥89 is still −0.69).
- SPY regime: works in SPY↑ (+0.43..+0.51) and SPY↓ calm; ≈ 0 in SPY↓ volatile.
- No dose-response in the 34/89 gap (low +0.43 / mid +0.39 / high +0.34); EMA89 above or below EMA200 both positive.
- Golden cross is a chase (−0.17, high gap −0.52); death cross is a contrarian buy, not a veto (+0.09, HOLDOUT +0.40).
- Overlap with seen eA (FURIE_STACK descriptive) declared in spec. Action: forward seal proposed; nothing live changes.

## candidate-audit (A5, audit.py — checks fixed before running, commit before run) — both KILL
Lake labels, day-mean over 7 purged validate folds 2009-22:

| check | H2 band dip | H3 EMA89 reclaim |
|---|---|---|
| level A (day-mean / event-mean) | +0.13 / +0.33 | +0.17 / +0.34 |
| without top-20 | +0.11 | +0.17 |
| **cost 50 bp** | **−0.37 KILL** | **−0.33 KILL** |
| idio (factor-free) | **−0.06 KILL** | +0.10 |
| trim 1/99 | **−0.05 KILL** | +0.01 |
| bands <21 / 21-89 / ≥89 | +0.03 / +0.22 / +0.21 | +0.14 / +0.28 / +0.38 |
| mass-day cap 10 / cooldown 20 | +0.12 / +0.15 | +0.25 / +0.21 |
| EMA plateau 30/80 · 30/100 · 40/80 · 40/100 | +0.14 · +0.10 · +0.11 · +0.05 | +0.20 · +0.19 · +0.22 · +0.14 |
| 2023-26 day-mean A (descr) | +0.24 | +0.35 |

- H2 = factor + tail: idio and trimmed mean ≤ 0 → a momentum/RS tilt carried by a few big winners. Dropped.
- H3 = real but small: survives factor removal, trim, mass days, cooldown, every EMA neighbour, every band and 2023-26 —
  killed only because +0.17 pp per 60-bar trade is below an extra 50 bp cost. Not a standalone trade; usable only as a
  timing / booster layer on top of another edge (needs its own sealed test).
