# EDGE_RITA_SEQ_V1 — NULL (and T3 invalid by design)

| | |
|---|---|
| Hypothesis (user) | "EDGE = the bottom, RITA = the exit from the bottom": an Edge fire, then a RITA entry code within 10 bars, entered at the RITA bar. |
| Test | Seal `5da76c392a1f9482`. 2021-10 → 2026-07. 24.5 % of Edge fires are followed by a RITA entry code within 10 bars. k = 3, α = 0.05/3. |
| Gate | ✗ T1 is +0.54 pp (lower bound +0.12) but below +1 pp, and negative in MINE. ✗ T2 is not significant. T3 is invalid: its comparator looks ahead (see below). |
| Verdict | **NULL.** Nothing into the Brain, no forward seal. |

## Tests

| Test | VERIFY [one-sided lower bound / CI], n | MINE | 2024 / 2025 / 2026 | PASS |
|---|---|---|---|---|
| T1 sequence entry at the RITA bar, adj | **+0.54** [LB +0.12], 44,542 | −0.05 | +0.06 / +0.87 / +0.84 | ✗ (< +1 pp, MINE < 0) |
| T2 RITA with a prior Edge vs RITA without one, within code | +0.48 [LB −0.35] | +0.14 | +0.24 / −0.02 / +1.52 | ✗ |
| T3 paired: RITA-bar entry − Edge-day entry (same fires) | −2.94 [CI −3.26, −2.62] | −2.85 | −2.65 / −2.78 / −3.70 | ✗ — **biased, see below** |

## The T3 flaw (my design error, documented)

T3 compared, for the Edge fires that WERE followed by a RITA code, buying on the Edge day against buying on the RITA bar.

But "followed by a RITA breakout" already means the price rose after the Edge day. The Edge-day leg is therefore conditioned on the future: its mean is +3.49, against +0.26 for all Edge fires. So −2.9 pp is not an honest cost of waiting.

The honest comparison is per trade, from what is known on each day:

| | VERIFY mean adj | MINE |
|---|---|---|
| Buy every Edge fire on its day | +0.26 [−0.02, +0.53] | +0.34 |
| Wait and buy only when RITA follows (T1) | +0.54 [one-sided LB +0.12] | −0.05 |

**Waiting is better in 2024-26 by about +0.3 pp per trade, and worse in 2021-23.** It also takes about a quarter as many trades. The effect is small and not stable.

## Descriptive

- Window length barely matters: 5 bars gives +0.53, 20 bars gives +0.52 (MINE −0.10 / −0.09).
- By code (VERIFY): PCONT +0.95, BR +0.64 (CI > 0), TCE +0.63, TCBR +0.18. All are ≈0 or negative in MINE.
- By price band: $8-21 +1.11 · $21-89 +0.68 · $89+ +0.13.
- By bars from Edge to RITA, k = 1..10: no pattern (+0.17 … +0.83).

## Reading

The bottom → breakout sequence is slightly positive in 2024-26 but does not clear the bar. It is not positive in 2021-23, and it barely beats simply buying the Edge fire. This matches the book's entry-timing result: waiting for strength rarely pays more than the pullback entry the Brain already uses.
