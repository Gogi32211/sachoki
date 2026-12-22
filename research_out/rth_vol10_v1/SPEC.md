# RTH_VOL10_V1 — regular-session volume ≥ 10× (liquid, ≥ $8)

The machine version is spec.json; this is a readable copy. The plan is the user's, from 2026-12-22. The companion study for the sub-$8 universe is RTH_VOL10_SUB8_V1 and is judged on its own.

## Question
Does a bar whose regular-session volume is at least 10× the previous session's regular-session volume improve the Book21 result? Entry is at the next open.

## Data contract
- **Feature table:** `data/svol.parquet`, built by features.py without any outcomes.
  - 6,329,075 rows, 6,915 symbols, 2022-01-03 .. 2026-12-21.
  - 0 duplicate (sym, d) rows; check_frame.py `--features` PASS.
  - Sources: B (listed) 5.71 M rows + C (delisted) 0.62 M rows. 1 overlapping key; B is kept.
- **Knowability:** RTH volume is known at 16:00 (13:00 on half days), AH volume by 20:00 of day t. Entry is the open of t+1, so there is no lookahead.
- **Join** on raw (sym, d) via `rows_of("sym")`. Match rate of liquid ≥ $8 frame rows (adjusted-close approximation) by year:

  | year | 2022 | 2023 | 2024 | 2025 | 2026 |
  |---|---:|---:|---:|---:|---:|
  | match rate | 95.7 % | 97.3 % | 97.3 % | 96.9 % | 96.8 % |

  Exact rates on the as-traded pool are reported in RESULT.
- **Survivor check:** C (delisted) names are covered only in part. The arm is compared inside the same pool, and the pool and arms are reported by source (B vs C).
- **Era:** the whole window is 2022-26. The 12-18 gainers look and the pasted 5,244-case analysis were also 2022-26, so this is not an out-of-sample test for 2004-21. The 1m A archive (2003-21) could add one later.
- **Ratio tails:** rth_ratio p99 is 13.2 and p99.9 is 256, because the previous day's RTH volume can be tiny. Results are reported in bands, and band 100×+ is reported separately.

## Arms
| arm | definition |
|---|---|
| RTH10 | rth_ratio ≥ 10 |
| bands | 5–10 / 10–20 / 20–50 / 50–100 / 100+ |
| ALL10 | frame volume / previous frame volume ≥ 10 (the existing V×10) |
| AHDEP10 | ALL10 and the ratio known at the close < 10 |
| RTHCONF10 | ALL10 and the ratio known at the close ≥ 10 |
| ORDINARY | rth_ratio < 2 |

## Outcome
- **R:** the Book21 R2 return. Entry at open t+1 plus 15 bp, 15 % hard stop, trail = clip(12 × ATR, 15, 60) %, 60 bars.
- **A3 decides:** R minus the mean R of its same date × price band × ATR quintile × 20-day $-volume quintile cell, taken over the pool. This is the matching on price, liquidity and ATR from the user's plan.

## Windows
MINE is 2022-24, VERIFY is 2025, HOLDOUT is 2026 (to 10-28). Windows are purged: the whole 60-bar horizon must end inside the window.

## Hypotheses (k = 2, α = 0.025)
- **H1:** RTH10 has positive A3 (booster).
- **H2:** AHDEP10 has negative A3 (veto).

## First test
If the MINE A3 on the claimed side is below +0.10 pp, the hypothesis STOPs. Its numbers are still reported.

## Bar
SUPPORTED needs all of the following:
- the pooled claimed-side A3 is at least +0.19;
- the block bound (20-day blocks) is beyond 0 at α = 0.025;
- at least 200 days, 100 tickers and 80 events;
- VERIFY is on the claimed side;
- HOLDOUT is on the claimed side, if it has at least 80 events;
- for H1 only: bands 10–20 and 20–50 are both on the claimed side (the plateau check).

WEAK means a pooled mean of at least +0.095 with a day-cluster bound beyond 0. Everything else is NULL. A band with fewer than 80 events is "not evaluated".
