# RITA_CONFIRM_V1 — NULL

| | |
|---|---|
| Hypothesis | A same-day RITA entry code **confirms** an Edge-board fire: an Edge fire WITH it beats an Edge fire WITHOUT it, inside the same setup. |
| Test | Seal `826b64fe2bd3cee3`. 326k Edge fires in Book.ok, 2021-10 → 2026-07. The outcome is Book adj, demeaned within each setup. Day-clustered bootstrap, k = 2, one-sided, α = 0.025. |
| Status of the data | Explored: "BR with Edge" was seen in RITA_V1. |
| Gate | ✗ Neither test reaches +1 pp in VERIFY. Both are negative in MINE. |
| Verdict | **NULL.** No forward seal, nothing into the Brain. |

## Tests (difference in pp, confirmed − not confirmed, within setup)

| Test | VERIFY diff [95 % CI] | n confirmed | MINE | 2024 / 2025 / 2026 | Raw means (confirmed / not) | PASS |
|---|---|---|---|---|---|---|
| T1 any RITA entry code | +0.15 [−0.34, +0.65] | 15,420 (4.7 %) | −0.06 | −0.19 / +0.16 / +0.77 | 0.54 / 0.25 | ✗ |
| T2 BR (4H tickers only) | +0.76 [**+0.10**, +1.48] | 3,984 (1.2 %) | **−0.28** | +0.36 / +0.38 / **+2.11** | 1.17 / 0.30 | ✗ (< +1 pp, MINE < 0) |

**Each code as the confirmer** (VERIFY difference): BR +0.84 · TCE +0.54 · PCONT +0.38 · BCONT +0.18 · LBR +0.17 · TCBR +0.04 · BRK −0.28. A RITA entry code anywhere in t-2..t adds +0.16.

## Reading

BR is the only confirmer whose VERIFY interval clears 0. But:
- the effect is below the +1 pp bar;
- 2026 alone (+2.1) carries most of it;
- it is negative in 2021-23.

This is the familiar pattern: concurrence is not confirmation (see the CROSS_STAR / LIQUID_CONCURRENCE / signal co-occurrence results). RITA codes and Edge fires behave as nearly independent layers. Together they look better in raw means mostly because the "with" group is the 2025-26 tape.
