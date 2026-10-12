# ZONE_V4 — simplified 15m colours, chosen on 2021-23, verified on 2024-26 · 2026-10-12 · spec `ad0987a8ae51b90e`

**How the colours were chosen (MINE 2021-08..2023-12 only, VERIFY untouched).**
1. GOLD_GRID_V1 (spec `28cb59d1`): a 10-cell grid inside the 🟨 square (|Δ|,|ΔO| ≤ 0.8). Every cell lifts turns by ×1.05..1.15 and the ΔO split adds nothing, so the whole square is one zone.
2. A Δ-band scan outside the square:
   - the turn lift rises with Δ = M − C: Δ ≤ −2 ×0.95 … Δ ≥ +2 ×1.15;
   - the |Δ| threshold (0.3 / 0.5 / 0.8) does not matter;
   - Δ ≥ 0 beats Δ < 0.
3. User's choice: 🟨 square; 🟪 = Δ ≥ 0 outside it; 🟧 = Δ ≤ −2; plus 🟦 and 🩵.

**VERIFY 2024-01..2026-09 (read once, k=10 Bonferroni).**

| colour | share of days | turn lift | CI (99.5 %) | 2024 / 25 / 26 | $21-89 | turn | return |
|---|---:|---:|---|---|---:|---|---|
| 🟦 O≥4.5·M≥3·C<0.8× | 0.7 % | **×1.45** | 1.39..1.51 | 1.55 / 1.42 / 1.38 | ×1.47 | PASS | FAIL |
| 🩵 own-p70 O and M, C<0.8× | 1.7 % | **×1.28** | 1.22..1.34 | 1.29 / 1.28 / 1.27 | ×1.28 | PASS | FAIL |
| 🟪 Δ ≥ 0 outside 🟨 | 8.6 % | ×1.12 | 1.08..1.17 | 1.13 / 1.11 / 1.13 | ×1.11 | PASS | FAIL |
| 🟨 \|Δ\|,\|ΔO\| ≤ 0.8 | 2.9 % | ×1.06 | 1.00..1.13 | 1.09 / 1.04 / 1.05 | ×1.08 | PASS | FAIL |
| 🟧 Δ ≤ −2 | **69 %** | ×0.955 | 0.91..1.00 | 0.96 / 0.96 / 0.95 | ×0.96 | PASS | FAIL (−0.53 pp, but 2026 +0.87) |

**TURN_PCT_V4** (the same zones as model states): +7.91e-4, which passes but is weaker than V3 (8.43). Per the spec, the model stays V3.

**Shipped (display only).**
- 15m cell: 🟦 → 🩵 → 🟪 (Δ ≥ 0, out of 🟨) → 🟨.
- 🟧 and 🟩 backgrounds removed: 🟧 Δ ≤ −2 is the ordinary day (69 %).
- 🎨 row squares 🟦 🩵 🟪 🟨.
- Ultra chips 🟪 Δ≥0 / 🟨; CSV zone names BLUE / CYAN / FUCHSIA / GOLD.
- 30m / 1H keep their old logic. No colour has a return edge; all are turn-chance context only.
