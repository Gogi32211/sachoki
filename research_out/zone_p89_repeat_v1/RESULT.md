# ZONE_P89_REPEAT_V1 — 0/2 NULL (first-test STOP: VERIFY H1 +0.92 pp < +1.5)

Seal 7955a5e2dc1d3e67 · k = 2 · α = 0.025 · side + · liquid-500 point-in-time · cells year × $-vol q × ATR q × position decile · 2026-11-21

| Test | MINE 2004-12 (seen) | **VERIFY 2013-21 (decides)** | HOLDOUT 2022-26 (unseen) | VERIFY block bound | VERIFY years | verdict |
|---|---|---|---|---|---|---|
| H1 P(UP break) lift, pp | +2.59 (n 1,023) | **+0.92** (n 838, 616 days) | +2.14 (n 390) | −3.60 | 6/9 | NULL (first-test STOP) |
| H2 Book60 M vs no-P89 zone days | −0.30 (median −1.15) | **−0.23** (median −0.41) | +1.90 (median −1.09; bb +0.22, 5/5) | −1.30 | 5/9 | NULL (first-test STOP) |

AMD parity: 2026-04-01 k = 3 (position decile 6), 04-02 k = 4 (decile 9), zone label UP.

## Descriptive (VERIFY)
- 1st P89 (k = 1): H1 −1.46 pp, H2 −0.77 — the first cross is nothing, as expected.
- First P50 per zone: H1 +1.21, H2 −0.34.
- All 3rd+ P89 days (several per zone): H1 +0.84, H2 +0.28 (bb −0.58).
- Full universe, one event per zone: H1 −0.92, H2 −0.31 (2/9 years).

## Notes
- The 2004-12 descriptive +4.6 pp shrank to +2.6 in the sealed one-event-per-zone MINE and to +0.9 on unseen VERIFY: a selection artefact (best of 30 cells).
- H2 in 2022-26 is positive (+1.90, 5/5 years, bound > 0), but medians are negative (−1.09) and VERIFY is −0.23: era / tail, the same 2022-26 pattern as SPIKE_DOWN_SUB50_V1. AMD 2026 is one of those cases.
- Break side ≠ money: even where P(UP) rises, Book60 M does not follow.
