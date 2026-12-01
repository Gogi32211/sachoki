# TZ_ARROWS_V2 — Z4 (auto procedure, run_auto.py)

**Verdict: NO Z4 arrows.** ↑ holds in 2013-21 but fades in 2022-26; ↓ fails out of sample.

Selection on 2004-12 only: |t| ≥ 2.5 (auto threshold — 33 atoms vs 1 on shuffled outcome), 17 families (12 ↑ / 5 ↓), score = #↑ − #↓ families, arrow at ±2.
Outcome: h20 market-excess, residual matched on era × ATR quintile × price band inside Z4.

| arm | era | share | n | Δ mean | Δ median | win % (vs none) | liquid-500 Δ |
|---|---|---|---|---|---|---|---|
| ↑ | 2004-12 (in-sample) | 10.3 % | 22 891 | +0.62 | +0.36 | 56.3 (53.5) | +0.69 |
| ↑ | 2013-21 | 10.7 % | 26 534 | +0.28 | +0.30 | 56.0 (53.0) | +0.28 |
| ↑ | 2022-26 | 11.9 % | 13 711 | +0.08 | −0.08 | 51.9 (49.2) | −0.13 |
| ↓ | 2013-21 | 1.1 % | 2 619 | −0.43 | −0.28 | 52.5 (53.0) | −0.60 |
| ↓ | 2022-26 | 1.1 % | 1 293 | +0.33 | +0.12 | 49.4 (49.2) | −0.83 |

↑ by year 2013-21: 7/9 positive (2013 −0.17, 2014 −0.41). 2022-26: 0.26 · 0.19 · 0.12 · 0.01 · −0.36 — a steady decay.
Score levels 2022-26 are flat (+2 +0.05, +3 −0.02, +4 +0.40), unlike Z6.

Main ↑ families: 🏛 E RD✗ / RD#2, CISD + struct, Atomic-R, QZ-Capit🏆RS, B ~↑L, qzc edge, SPRING.
Main ↓ families: D A✗, E BASE↑#2, SOS→A, C ↓U, MA200✓↑.

Files: run_Z4_auto.out, RESULT_Z4_auto.json. Compare RESULT_Z6.md (Z6 ↑ holds in both OOS eras → enabled, forward TZ_ARROWS_V2_FWD).
