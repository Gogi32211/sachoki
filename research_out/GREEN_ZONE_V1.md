# GREEN_ZONE_V1 — the user's 🟩 15m zone · 2026-10-12 · spec `6be2e9e672310f6f`

**Zone.** 🟩 = not 🟦, 0.3 < |Δ| ≤ 0.8 and 0.3 < |ΔO| ≤ 0.8 (Δ = M − C, ΔO = O − M, 0.1-rounded 15m O/C/M). It is user-set; nothing was fitted. It covers 1.10 % of ticker-days.

**Testing.** k=3 Bonferroni (98.33 % day-clustered CI); VERIFY 2024..2026-09 read once (H3 to 2026-07-16).

| H | result | CI | 2022 / 23 / 24 / 25 / 26 | $21-89 | verdict |
|---|---:|---|---|---:|---|
| H1 turn lift vs uncoloured, same location | **×1.096** | 1.037..1.162 | 1.09 / 1.15 / 1.14 / 1.08 / 1.08 | ×1.11 | **PASS** |
| H2 🟩 as its own TURN% zone, dBrier ×1e-4 | −0.10 | −0.16..−0.05 | −0.12 / −0.15 / −0.02 | −0.09 | FAIL (slightly worse) |
| H3 xbook 🟩 − uncoloured, pp | +1.62 | 0.67..2.52 | −0.8 / +2.2 / +3.5 / +3.1 / −2.1 | −0.78 | FAIL (3/5 years, $21-89 negative) |

**Reading.**
- 🟩 is a weak turn marker: about 10 % more pivots than an uncoloured bar at the same location, in every year. For comparison, 🟦 is ×1.47.
- It does not improve 🔄 TURN%: the zone is rare, and the extra split costs more than it adds.
- The return effect is real in pooled 2024-25 but flips in 2022 and 2026 and is negative in $21-89. Not an edge.

**Built (as the spec allows for H1 only).** A tooltip note on the 🟩 cell. Nothing else changes.
