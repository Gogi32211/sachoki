# RITA_PAIR_V1 — NULL (0 of 5 pairs)

| | |
|---|---|
| Hypothesis (user) | A RITA code with the SAME logic, at the same place (t-2..t), strengthens or filters the matching Edge family. |
| Test | Seal `395da300c096dfac`. Pairs chosen by logic and by RITA_OVERLAP_V1 lift, without looking at outcomes. Within each family: with vs without the matching code. k = 5, α = 0.01 each. |
| Gate | ✗ No pair reaches +1 pp. Every difference sits around 0 and flips sign between MINE and VERIFY or across years. |
| Verdict | **NULL.** No booster and no filter. |

| Pair | Family n | With share | VERIFY diff [98 % CI] (with / without means) | MINE diff (with / without) | 2024 / 2025 / 2026 |
|---|---|---|---|---|---|
| P1 HB15 + TCPB/PB | 28,303 | 17.7 % | −0.08 [−1.45, +1.22] (0.99 / 1.07) | +0.43 (0.90 / 0.47) | +0.75 / 0.00 / −1.51 |
| P2 ATM + TCPB/PB | 58,245 | 7.4 % | −0.10 [−2.17, +1.87] (0.48 / 0.58) | +0.32 | +0.38 / +0.96 / −2.79 |
| P3 🧊CF + CMP/BASE | 29,031 | 12.3 % | +0.63 [−0.92, +2.02] (2.28 / 1.65) | −0.42 (0.49 / 0.91) | +1.84 / −0.73 / +0.86 |
| P4 G3 family + PB/TCPB | 60,655 | 6.0 % | +0.04 [−2.13, +1.67] | −0.46 | +1.41 / +0.67 / −2.70 |
| P5 PAR + BRK | 90,502 | 8.3 % | −0.30 [−1.01, +0.43] (0.17 / 0.47) | −0.18 | −0.64 / −0.57 / +0.90 |

The same-day-only variant (descriptive) is no better: P1 −1.15, P2 −1.38, P3 +0.42, P4 −1.66, P5 −0.27.

## Reading

A RITA code with the same logic neither strengthens nor filters our matching Edge families. The edges already capture the place; a second formula for the same place adds no information.

This is the same "concurrence is not confirmation" result as CROSS_STAR, LIQUID_CONCURRENCE and RITA_CONFIRM_V1. With P5, BRK on a PAR fire is, if anything, slightly worse.
