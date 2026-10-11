# TURN_PLUS_TF_V1 — 🔄+ on 🔄30m / 🔄1H · 2026-10-11 · spec `efcf55b52d985daa`

**Design.**
- The TURN%+ layer (bar anatomy + RSI/CCI + 1H/4H, crossed with side) on logit(🔄30m) / logit(🔄1H) instead of logit(🔄15m).
- Control: the same base recalibrated.
- Fitted on MINE 2021-08..2023-12; k=2, Bonferroni; VERIFY 2024-01..2026-09 read once.

| | dBrier ×1e-4 | CI (98.75 %) | 2024 / 25 / 26 | $21-89 | cal err | top decile (base) | verdict |
|---|---:|---|---|---:|---:|---|---|
| 🔄+15m (reference) | 117.9 | 107.1..128.2 | 131.3 / 115.8 / 106.5 | 118.3 | 0.80 | 58.7 % (46.9) | — |
| **H1 🔄+30m** | 117.9 | 108.6..127.5 | 131.1 / 115.7 / 106.9 | 118.2 | 0.73 | 58.7 % (46.9) | **PASS** |
| **H2 🔄+1H** | 118.5 | 108.2..129.4 | 132.0 / 116.3 / 107.2 | 118.9 | 0.79 | 58.7 % (46.8) | **PASS** |

**Descriptive.** Both are nearly the same number as 🔄+:
- 🔄+30m vs 🔄+: corr 0.9986, median |diff| 0.26 pp;
- 🔄+1H vs 🔄+: corr 0.9982, median |diff| 0.31 pp.

The bar / RSI / 1H layer carries the forecast, whichever volume cell is underneath.

**Built.**
- Superchart rows 🔄+30m / 🔄+1H, each under its 🔄30m / 🔄1H row.
- Refit on 2021-08..2026-09 → `backend/data/turn_plus_tf_model.json`; module = sklearn.
- Live = independent recompute, RKLB 600/600.
