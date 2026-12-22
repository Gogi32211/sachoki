# RTH_VOL10_SUB8_V1 — regular-session volume ≥ 10× in the sub-$8 universe

This is the companion of RTH_VOL10_V1. It is judged on its own, which is the user's requirement: the earlier 408 winners had a median price of $1.08, and Book21's $8 floor excludes them.

## Universe
- As-traded close from $0.50 up to $8.
- 20-day $-volume of at least $1 M.
- Finite ATR.
- Book 2.1 rules for the horizon and for ended series; no Russell recon days; no bad-print window.

## Cost
- 0.50 % per side decides.
- 0.15 % per side is reported as an upper bound.

## Cells
Price bands are under $1, $1–3 and $3–8. Matching uses the same ATR and $-volume quintiles as RTH_VOL10_V1, cut on this pool.

## Features, arms, windows, hypotheses, first test and bar
All are identical to RTH_VOL10_V1 (H1 RTH10 booster, H2 AHDEP10 veto, k = 2).

## Data contract
- **Match rate** of sub-$8 frame rows to session rows (adjusted-close approximation) by year:

  | year | 2022 | 2023 | 2024 | 2025 | 2026 |
  |---|---:|---:|---:|---:|---:|
  | match rate | 66.6 % | 77.6 % | 82.7 % | 86.2 % | 90.6 % |

  The missing rows are mostly delisted names that are not in the 1m C archive.
- **Survivor tilt:** the pool keeps survivors more often in early years. Arms are compared inside the pool, and results are reported by source (B vs C).
- **Bad-print guard:** a run without the guard is reported, because penny names can have genuine bars more than 2× the previous close.
