# UP_COMBO_MINE_V1 — spec (sealed 2026-12-14; plan approved by the user "ki, daiwye")

**Task (the user's).** Find a combination of signals on one bar after which a rise is more likely than a fall.
**Base rate.** An ordinary liquid bar already leaves upward (first ±2 ATR close within 20 bars) about 54-55 % of the time. The target is a combination above that, on a period the search never saw.

## Data contract
- Rows: the 2,788,545 liquid-500 EVAL rows of CODE_LEVEL_CLUSTER_V1 (2004-26); `check_frame.py --features`: PASS, no warning.
- Signals: 1,527 atoms on bar t (of 2,376 lake atoms with 20-year coverage, FURIE excluded) incl. 61 context atoms (P:* quintiles, C:rs, C:spy), each on ≥ 5,000 and ≤ 60 % of the 2004-12 rows.
- Excluded from mining: every TZ-row atom with an arrow (the arrows were selected on 2004-12 outcomes and already read on 2013-21). Plain TZ W / TZ M codes stay.
- Knowability: lake atoms on bar t; the label is computed in test.py from t+1. HOLDOUT 2022-26 is not clean for marks designed on 2021-26 — it only has to keep the sign.

## Procedure (all selection on MINE 2004-12)
singles (day-clustered t) → 250 best → de-duplicate (Jaccard > 0.8) → 80 → all pairs → the 40 best pairs × a third atom → filters (n ≥ 5,000, ≥ 500 per half, effect ≥ +3 pp, positive in 2004-08 and 2009-12)
→ sorted by t → **ten frozen** (no near-copies, no nested refinements). Effect = arm minus rest of the label after day and cell effects (year × ATR × price band × pos20 × 10-bar range).

## Verdict (k = 10, α = 0.005)
SUPPORTED: VERIFY effect ≥ +3 pp, block bound > 0, HOLDOUT effect > 0, ≥ 200 days, ≥ 100 tickers, and raw P(up) of the arm > the rest and > 50 %. WEAK: ≥ +1.5 pp and block bound > 0.
PLACEBO: the same pipeline on labels moved between tickers of the same year (day effects and serial dependence kept) must give 0 SUPPORTED, else every verdict is UNRELIABLE.

## Pre-seal review (independent agent)
No leak into the selection, no crash path. Fixed before sealing: hollow within-day shuffle → ticker placebo; arrow atoms excluded; WEAK on the block bound; raw P(up) conditions; nested refinements barred; day-constant atoms skipped; frame assertion.
Money (M, market excess, Book exit) is reported for the ten and decides nothing.
