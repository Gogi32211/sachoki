# OC_EQ_V1 — opening 15m volume ≈ closing 15m volume (Δ ≈ −ΔO) · 2026-10-12 · spec `262dc26a0342e5e8`

**Design.**
- EQ = |O − C| ≤ 0.2 (15m O / C rounded to 0.1). It covers 2.09 % of ticker-days. Δ = −ΔO is the same thing as O = C.
- Control: other bars in the same location × O-quintile × C-quintile stratum.
- k=2, Bonferroni (97.5 % CI); VERIFY 2024-26 read once.

| H | VERIFY | CI | 2022 / 23 / 24 / 25 / 26 | $21-89 | verdict |
|---|---:|---|---|---:|---|
| H1 turn lift | ×0.995 | 0.953..1.037 | 0.98 / 1.01 / 0.98 / 1.00 / 1.00 | ×1.04 | NULL |
| H2 xbook, pp | −0.11 | −0.66..0.41 | −0.5 / +0.1 / −0.3 / +0.3 / −0.5 | −0.03 | NULL |

**Verdict.**
- O ≈ C carries no information beyond the levels of O and C themselves.
- The matching 🔄 / 🔄+ values on such bars are chance: TURN% = TURN%+ on 4.2 % of O = C days vs 4.5 % of all other days.
- Nothing built.
