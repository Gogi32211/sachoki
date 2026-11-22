# ZONE_EXIT_STRENGTH — descriptive, MINE 2004-12 (`describe.py` → describe.out, ZONE_EXIT_STRENGTH_MINE.json)
Exit strength at the exit bar (ATR distance beyond the box, volume / avg20, close position in the bar) → Book60 M from the next open;
residual vs same-direction exits in year × $vol × ATR × band × box-width × zone-type cells.
- First test (UP exits, liquid-500): no ladder |top − bottom| ≥ 0.5 with CI ≠ 0 → STOP for the buy-the-breakout question.
- UP exits: strength barely matters and if anything strong is slightly BETTER, not worse: ext ≥ 1.5 ATR − 0.5-0.75: liquid +0.14
  [−0.60, 0.97], full +0.35 [−0.05, 0.73] 8/9; vol ≥ 2.5× − <1×: liquid +0.44 [−0.28, 1.13] 7/9, full +0.31 [−0.03, 0.69]. Not monotone.
- DOWN exits (the buyer's side, post-hoc): strong breakdowns are worse to buy after —
  vol ≥ 2.5× − <1×: liquid −1.16 [−2.03, −0.11] (monotone, bottom > top 7/9, median −0.59), full −0.45 [−0.91, 0.01];
  ext ≥ 1.5 ATR − 0.5-0.75: liquid −0.62 [−1.55, 0.26], full −0.59 [−1.01, −0.13] 7/9; grid strong − weak liquid −0.58, full −0.40;
  close in the TOP third of a breakdown bar (full) −0.70 [−1.42, −0.02].
  Weak breakdowns (low volume, just past the box) M +0.3..+1.1 = buyable dips; heavy breakdowns = no capitulation bounce.
Post-hoc on DOWN; 2013-26 untouched → sealable as a veto (e.g. on Edge / Brain buys right after a heavy zone breakdown).
