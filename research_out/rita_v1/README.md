# RITA_V1 — NULL (0 of 7 entry codes)

| | |
|---|---|
| Hypothesis | The entry codes of the user's three Pine indicators (the RITA row) pay under the Book exit against an ATR-matched control. |
| Test | Seal `f2e48361f6d97195`, committed in `0dac96b` before any outcome. 221,465 RITA rows inside Book.ok, 2021-10 → 2026-07. k = 7, one-sided, α = 0.05/7. The bootstrap is day-clustered. |
| Gate | ✗ No entry code reaches +1 pp in VERIFY. Six of the seven have a lower bound ≤ 0, and five of the seven are negative in MINE. |
| Verdict | **NULL** for every entry code. Nothing enters the Brain. |
| Weakness | None hidden. Sample sizes are large (3.5-16.8k per code in VERIFY). Effects are small and unstable across years. |

## Entry codes

Mean adj per trade, in pp.

| Code | VERIFY mean [lower bound], n | MINE | 2024 / 2025 / 2026 | Without an Edge fire | With an Edge fire | Stop-outs | Verdict |
|---|---|---|---|---|---|---|---|
| LBR | +0.32 [−0.18] 16,073 | +0.01 | −0.13 / +0.42 / +1.02 | +0.25 | +0.46 | 25 % | NULL |
| BRK | −0.02 [−0.73] 11,560 | −0.15 | −0.55 / +0.22 / +0.63 | −0.12 | +0.22 | 25 % | NULL |
| BCONT | +0.45 [−0.28] 5,974 | −0.35 | −0.29 / +0.65 / +1.79 | +0.42 | +0.53 | 25 % | NULL |
| TCE | +0.61 [−0.07] 15,164 | −0.19 | +0.42 / +1.69 / −0.37 | +0.52 | +0.97 | 37 % | NULL |
| TCBR | +0.34 [−0.38] 12,961 | −0.03 | +0.30 / +1.56 / −1.01 | +0.30 | +0.56 | 37 % | NULL |
| PCONT | +0.55 [−0.52] 10,099 | −0.15 | −0.47 / +1.68 / +0.33 | +0.46 | +0.85 | 44 % | NULL |
| BR | +0.65 [**+0.08**] 16,788 | −0.09 | +0.35 / +0.69 / +1.12 | +0.49 | +1.17 | 30 % | NULL (< +1 pp, MINE < 0) |

## Setup codes (descriptive, VERIFY, 95 % CI)

| Code | VERIFY mean [95 % CI] | MINE |
|---|---|---|
| RC | +0.79 [+0.12, +1.46] | +0.38 |
| TCR | +0.69 [+0.10, +1.30] | −0.16 |
| 4BR | +0.61 [+0.14, +1.08] | −0.06 |
| CMP | +0.49 [+0.08, +0.87] | +0.13 |
| DCL | +0.48 | +0.05 |
| PB | +0.48 | +0.64 |
| TEST | +0.42 | −0.25 |
| BASE / COMP | +0.38 | +0.05 |
| TCPB | +0.05 | +0.21 |

BASE and COMP are identical by construction: the Pine starts a cycle only when compression is true, so both print on the same bar.

## Reading

- Every RITA code sits a little above zero in 2024-26, at +0.3 to +0.8 pp. In 2021-23 they sit near or below zero.
- None reaches the pre-set +1 pp per trade. The year-to-year sign flips: TCE and TCBR are strong in 2025 and negative in 2026, BRK is negative in 2024.
- **Where RITA does a little better, it does so together with an Edge fire.** Every entry code is higher with a same-day Edge fire than without one. Alone, they add roughly +0.25 to +0.5 pp, below any useful bar.
- **Price.** The $89+ band is about zero for every code. Whatever positive there is lives in $8-89.
- This is consistent with the book's long-standing finding: breakout and continuation "strength" entries rarely beat a matched control. See What actually works ("fade strength / buy weakness") and Entry timing ("strength-chase loses").

**Consequence.** The RITA row stays as a display layer in Superchart, the CSV and the Ultra filters. Nothing changes in the Brain. No parameter sweep follows; per the stop rules, the Pine defaults stay.
