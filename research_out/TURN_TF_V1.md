# TURN_TF_V1 — 🔄 TURN% on the 💥30m / 💥1H cells · 2026-10-11 · spec `df08e8e356e558ef`

**Design.**
- The same model as TURN_PCT_V1: location (20) × cell state, K=200, fitted on MINE 2021-08..2023-12.
- The cell is built from the 15m bars grouped into 30 / 60-minute blocks (2 decimals).
- The O-level edges are frequency-matched to 15m on MINE: 30m 1.38 / 2.98, 1H 1.35 / 2.6.
- k=3, Bonferroni; VERIFY 2024-01..2026-09 read once.

| | dBrier ×1e-4 | CI (99.17 %) | 2024 / 25 / 26 | $21-89 | top decile | cal err pp | verdict |
|---|---:|---|---|---:|---:|---:|---|
| reference: 🔄15m (V1 design) | 8.51 | 7.13..9.94 | 10.4 / 8.8 / 6.2 | 8.17 | 47.0 % | 1.24 | — |
| **H1 🔄30m** vs location | 8.42 | 6.92..10.02 | 10.5 / 8.9 / 5.8 | 8.06 | 47.0 % | 1.19 | **PASS** |
| **H2 🔄1H** vs location | 7.72 | 6.28..9.13 | 9.6 / 8.2 / 5.3 | 7.25 | 46.9 % | 1.02 | **PASS** |
| **H3** 15m+30m+1H vs 15m | 0.95 | 0.52..1.48 | 1.74 / 0.98 / 0.12 | 0.86 | 47.0 % | 1.32 | **PASS (small)** |

The VERIFY base rate is 19.9 %.

**Reading.**
- 30m and 1H work about as well as 15m: the 1H cell is a little weaker, 30m almost identical.
- Together they add only ~11 % of what the 15m cell adds over location. The 2026 contribution is near zero, and the top decile is unchanged.
- This is the same volume, regrouped.

**Built (user-approved plan).**
- Superchart rows 🔄30m / 🔄1H.
- Cells refitted on 2021-08..2026-09 → `backend/data/turn_tf_model.json`.
- One implementation: `turn_pct.tf_state_codes` / `tf_turn_pct`.
- Live equals the research path on RKLB, 600/600.

🔄 / 🔄+ were not upgraded (H3 gain too small; offered to the user).
