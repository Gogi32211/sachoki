# VOLTGT_FWD_V1 — sealed 2026-11-05 (forward)

**Question.** On Edge fires after the seal, does the vol-target slot limit (10 × clip(16 % / SPY 20-day vol, 0.3, 1))
give a better account than always 10 slots?

**Origin.** REGIME_EXPO_V1: BETTER on 2004-21 (2008 −51 → −23 %), but 2022-26 only 14/50. Shown in the Brain as a
shadow line (report-only), not applied.

**Forward.** Fires 2026-11-06 → 2027-11-05, the REGIME_EXPO_V1 engine unchanged, 50 paired runs. Read on/after
**2028-02-07**, once.

**Bar.** INACTIVE if the limit bites on < 5 % of sessions (no verdict, shadow continues). CONFIRMED = Sharpe better
≥ 35/50 and median maxDD not worse. REFUTED = ≤ 15/50. Else NO_CLEAR_DIFFERENCE.

**If confirmed.** A proposal for the user's ✅ to apply it. REFUTED → the shadow line is removed.
