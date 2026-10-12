# ZONE_V3 — 🟧 becomes the mirror of 🟪 (|ΔO| < 0.3, Δ any) · 2026-10-12 · spec `f62ba6513a5c636f`

**Change (user's choice "3", after seeing the numbers below).**
- 🟧 = |ΔO| < 0.3 (Δ any).
- 🟪 = |Δ| < 0.3 and not 🟧.
- 🟩 = 0.3 ≤ |Δ|,|ΔO| ≤ 0.8.
- Display and the 🔄 model both moved. 30m/1H keep 🟧 = both small.
- Disclosure: VERIFY re-read again under a user-made definition change (V1 → V2 → V3).

| re-measured | V2 | V3 | verdict |
|---|---:|---:|---|
| 🔄 TURN% vs location, dBrier ×1e-4 | 8.54 | **8.43** (CI 7.38..9.46; 10.4 / 8.7 / 6.1; $21-89 8.06; top decile 47.0 %; cal 1.26 pp) | PASS |
| 🔄+ (F2+F4+F5) vs 🔄 | 117.95 | **117.81** (CI 108.8..127.6; top decile 58.7 %; cal 0.76 pp) | PASS |
| 🟩 xbook | +1.24 pp, FAIL | +1.26 pp, FAIL (3/5 years, $21-89 −1.5) | FAIL |

**Display-zone turn lifts (V3, all years).**

| zone | share of days | turn lift |
|---|---:|---:|
| 🟦 | 0.70 % | ×1.46 |
| 🟪 | 3.02 % | ×1.11 |
| 🟩 | 1.58 % | ×1.09 |
| **🟧** | **9.34 %** | **×1.00** |
| none | 85.4 % | ×0.99 |

**Read.**
- The turn information lives in a small Δ (M ≈ C). A small ΔO (O ≈ M) carries none.
- The new 🟧 lights 9 % of days and means nothing for turns. It is kept because the user chose it.
- 🔄 is marginally weaker than V2 (8.43 vs 8.54) but passes.

**Shipped.**
- TURN_PCT_V3 and TURN_BOOST_V3 refits; V2 kept as `*_v2.json`.
- Zone order in `turn_pct.py`, rebuilt store, regenerated Pine, frontend 🟧 rule; tooltip and chip labels state ×1.00.

**Parity.** Pine = module 20k/20k; live = store 900/900; Ultra = store; screen 300/300.
