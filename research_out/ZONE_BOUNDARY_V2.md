# ZONE_BOUNDARY_V2 — 0.3 moves from 🟧/🟪 into 🟩, everything re-measured · 2026-10-12 · spec `72389ee401d30b49`

**Change (user's, not outcome-chosen).**
- 🟧 / 🟪: |Δ| < 0.3 (and |ΔO| < 0.3 for 🟧).
- 🟩: 0.3 ≤ |Δ|, |ΔO| ≤ 0.8.
- 🟦, 🩵 and 30m/1H are unchanged.
- Disclosure: VERIFY 2024-26 had already been read once for V1. This is a re-read under a definition the user changed.

| re-measured | V1 (≤ 0.3) | V2 (< 0.3) | verdict |
|---|---:|---:|---|
| 🔄 TURN% vs location, dBrier ×1e-4 | 8.50 | **8.54** (CI 7.45..9.61; 2024/25/26 10.6/8.9/6.1; $21-89 8.18) | PASS (all 5 checks) |
| 🔄 top decile / calibration | 47.0 % / 1.21 pp | 47.0 % / 1.29 pp | — |
| 🔄+ (F2+F4+F5) vs 🔄, dBrier ×1e-4 | 117.98 | **117.95** (CI 108.9..127.6) | PASS |
| 🔄+ top decile / calibration | 58.7 % / 0.75 pp | 58.7 % / 0.77 pp | — |
| 🟩 turn lift vs uncoloured | ×1.096 | **×1.100** (CI 1.04..1.16, 5/5 years) | PASS |
| 🟩 as its own TURN% zone | −0.10 | −0.11 | FAIL |
| 🟩 xbook | +1.62 pp (3/5 years) | +1.24 pp (3/5 years, $21-89 −1.5) | FAIL |

**Display-zone turn lifts under V2 (all years, vs location).**

| zone | share of days | turn lift |
|---|---:|---:|
| 🟦 | 0.70 % | ×1.46 |
| 🟪 | 3.02 % | ×1.11 |
| 🟧 | 0.27 % | ×1.09 |
| 🟩 | 1.58 % | ×1.09 |
| none | 94.4 % | ×0.99 |

**Shipped.**
- TURN_PCT_V2 cells refitted on 2021-08..2026-09 → `backend/data/turn_pct_model.json` (V1 kept as `turn_pct_model_v1.json`).
- 🔄+ layer refitted on the V2 base → `turn_plus_model.json` (V1 kept as `turn_plus_model_v1.json`).
- `turn_pct.state_codes` uses the strict zone; the nightly store is rebuilt; the Pine export is regenerated; frontend zones are strict.

**Parity.**
- Pine tables = module on 20,000 rows.
- Live = store 900/900 (AAPL/RKLB/BAC).
- Ultra = store.
- The Superchart cell colours match the rule on 300/300 bars.

**Side fix.** The live 🔄 location now reads the DB daily rows, so live = store exactly. The display bars carry unrounded highs (53.995 vs 53.99) that flipped a new-10-day-high tie on BAC 2025-11-10.
