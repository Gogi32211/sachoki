# MDRY_RALLY_V1 — dry rally → top (sealed 2026-11-21, k = 3, α = 0.0167, side −)

**Origin.** AMD Oct 2025: the rally 235 → 264 ran on drying volume (1m dry share 47-76 %, rvol 0.4-0.6), topped 11-03, fell −22 %.
User approved the plan ("ki, daluqe da gaushvi").

**Event** (detect.py, causal, entry next open):
- rally = close ≥ +15 % above the 20-bar lowest close AND close ≥ 97 % of the 20-bar highest high
- rv5 = 5-day mean volume ÷ mean volume of the 20 days before them
- DRY = rally ∧ rv5 ≤ 0.60 · WET = rally ∧ rv5 > 1.00 · first bar of an episode (none in the previous 20 bars)

**Tests** (Book60, M = raw − same-day mean of eligible bars):
- H1 DRY mean M ≤ −0.19 (veto)
- H2 DRY − WET in the same month × ATR quintile ≤ −0.19 (dryness, not the rally)
- H3 among DRY: top − bottom tercile of 1m dry% (minutes < 0.5 × slot mean, last 5 sessions vs the 20 before; m1.py), same year × price band ≤ −0.19

**First test:** MINE 2004-12 value > −0.10 → STOP for that arm.
**Bar:** pooled MINE+VERIFY ≤ −0.19, block bound < 0 at α, sign in MINE and VERIFY, ≥ 12/18 years, ≥ 200 days, ≥ 100 tickers → SUPPORTED; half the bar + day bound → WEAK.
**HOLDOUT 2022-26 descriptive only** (the idea came from AMD 2025).
