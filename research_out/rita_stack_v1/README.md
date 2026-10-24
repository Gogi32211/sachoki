# RITA_STACK_V1 — NULL

| | |
|---|---|
| Hypothesis | Several RITA signals on one bar pay where single ones do not. |
| Test | Seal `c9ca81e50d6d94ae`. All RITA bars inside Book.ok, 2021-10 → 2026-07. Outcome: Book adj. k = 2, one-sided, α = 0.025. Day-clustered. |
| Gate | ✗ T1 (≥ 2 entry codes) is worse than a single code. ✗ T2 (≥ 2 scripts) has a lower bound > 0 but is below +1 pp and ≈0 in MINE. |
| Verdict | **NULL**. Nothing into the Brain. |

## Tests

| Test | VERIFY mean [95 % CI], n | MINE | 2024 / 2025 / 2026 | PASS |
|---|---|---|---|---|
| T1 ≥ 2 entry codes on the bar | +0.28 [−0.18, +0.71], 19,243 | −0.15 | 0.00 / +0.87 / −0.05 | ✗ |
| T2 ≥ 2 different scripts on the bar | **+0.72** [+0.26, +1.18], 22,114 | −0.03 | +0.35 / +1.18 / +0.78 | ✗ (< +1 pp, MINE ≈0) |

## Ladders (VERIFY mean, MINE)

| Count | Entry codes on the bar | Scripts on the bar |
|---|---|---|
| 1 | +0.54 (MINE −0.07) | +0.40 (MINE +0.11) |
| 2 | +0.22 (−0.14) | +0.74 (−0.11) |
| 3+ / 3 | +0.50 (−0.20) | +0.59 (+0.55) |

**Comparing ≥ 2 with exactly 1, in VERIFY:**
- entry codes: −0.26 [−0.63, +0.08];
- scripts: +0.33 [−0.05, +0.71].

Neither ladder rises steadily with the count.

## Most frequent combinations (descriptive, VERIFY mean, n; MINE)

| Combination | VERIFY mean | n | MINE |
|---|---|---|---|
| BASE COMP *(always together, by construction)* | +1.12 | 6,955 | +0.44 |
| 4BR BR | +0.76 | 6,355 | −0.28 |
| PB RC | +0.65 | 2,769 | +0.94 |
| TCR TCE | +0.64 | 1,857 | −0.99 |
| DCL 4BR BR | +0.39 | 2,094 | +0.48 |
| TCE TCBR | 0.00 | 2,551 | +0.66 |
| BASE COMP TEST | −0.01 | 2,173 | −0.43 |
| BASE COMP TEST LBR | −0.18 | 1,718 | −0.52 |
| DCL 4BR | −1.06 | 1,203 | +0.96 |
| BASE COMP LBR BRK | −1.37 | 1,250 | −0.12 |

**Same-day Edge, VERIFY:**
- T1: +0.95 with an Edge fire, +0.06 without;
- T2: +1.04 with an Edge fire, +0.61 without.

**Price bands for T2:** $8-21 +0.93 · $21-89 +1.02 · $89+ +0.22.

## Reading

Stacking RITA codes does not add up. More entry codes on one bar is no better than one. The combinations that look best are the QUIET ones, not the breakouts:
- BASE+COMP, the start of a base, has no breakout yet;
- PB+RC is a pullback and reclaim.

The breakout stacks (BASE COMP LBR BRK −1.37, DCL 4BR −1.06) are the worst.

This matches the book's long-standing finding: buying quiet / weakness beats chasing breakout strength. The BASE+COMP observation is descriptive and was found here, so it could only be tested on data nobody has seen (a forward seal). It is not a result.
