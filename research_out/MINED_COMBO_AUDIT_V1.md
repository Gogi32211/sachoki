# MINED_COMBO_AUDIT_V1 — the brain miner's four "stable" combos

Sealed 2026-10-23, seal `00b8bf299a86c777`. Descriptive, k = 0. Code and output are in `research_out/mined_combo_audit_v1/`.

**Method.** The frame is edge_replay `_frame(64, 3M)`, rebuilt today after the intraday-loader fix. Each combo is checked with:
- the miner's own exit;
- the book exit vs an ATR-matched control;
- a day-cluster analysis;
- lift vs the rest of the base;
- 500 placebos;
- an era split.

## Verdict: all four are one market event, the April-2025 tariff crash rebound

| combo | n / distinct days | biggest day | adj (book exit vs control) [CI] | MINE adj (n) | VERIFY adj (n) | 2025 share |
|---|---|---|---|---|---|---|
| z9hl · CONF | 39 / 14 | **2025-04-11: 24 fires** | +8.66 [+1.37, +17.84] | −1.80 (5) | +10.20 (34) | 77 % |
| z1gt36 · 15mZ | 43 / 14 | **2025-04-07: 29 fires** | +10.81 [+1.77, +14.70] | +7.59 (9) | +11.66 (34) | 70 % |
| z1gcrown · 🔑KEY | 877 / 146 | **2025-04-08: 557 fires** (+04-10: 60) | +7.01 [−1.78, +9.49] | +1.14 (128) | +8.01 (749) | 73 % |
| z1gcrown · 15mZ | 1,040 / 192 | **2025-04-08: 565 fires** (+04-10: 130) | +5.80 [−2.01, +8.98] | +0.99 (180) | +6.81 (860) | 71 % |

**Reproduction.** The miner's exit (stop 10 %, fixed 25 % trail) reproduces the registry exactly: medians +17 / +20 / +17 / +16 %, n 41 / 45 / 899 / 1,004. So the numbers are real; what they measure is the issue.

**Concentration.**
- Best-2-day share of the summed adj: 80 % / 84 % / 102 % / 103 %. Above 100 % means the remaining days net negative.
- z1gcrown per year, outside 2025:

  | combo | 2022 | 2023 | 2024 | 2026 |
  |---|---:|---:|---:|---:|
  | z1gcrown · 🔑KEY | +1.9 | −0.9 | −0.2 | +1.0 |
  | z1gcrown · 15mZ | +1.7 | −1.1 | −4.2 | −0.2 |

**Conditioners.**
- On z1gcrown, 🔑KEY and 15mZ hold on 75-90 % of the base's fires, so they barely filter.
- Their "lift vs rest" (+8.7) and placebo percentile (1.0) come from the rest falling on other, ordinary days. They are not selection.

## Why the miner's gates passed them

- Every gate counts **trades, not days**: n ≥ 40, positive-year fraction, worst year, DSR, PBO.
- One crash day with 557 simultaneous fires is one observation, yet it counts as 557. See `feedback-day-clustered-accounting`.
- The train/verify split by calendar year puts the whole event into "verify", which then looks like replication.
- The fixed-25 % exit is not the book exit, though the book exit gives the same picture.

## Recommendations (the user decides)

1. **Retire the four M_* combos** in the brain registry, or keep them flagged "single-event (2025-04)". The miner would re-promote them weekly unless its gate changes.
2. **Fix the miner gate.** Count distinct signal days (e.g. ≥ 30) and reject a combo whose best day carries > 20-25 % of its summed return. Measure lift and walk-forward on day-clustered means.
3. **Re-audit the three bases** (z9hl, z1gt36, z1gcrown, all 🟡watch) the same way. Their base adj (+4.9 / +7.0 / +4.9) very likely leans on the same April-2025 days.
