# REGIME_ALL_V1 — sealed 2026-11-07

**Question.** Does the market regime reliably tell **which** signals work? The user asked to test "absolutely all signals with this logic". There are three regimes:
- **ANALOG**: like today (calm, narrow, rotating);
- **STRESS**;
- **BROAD**.

**Atoms.** Every lake atom with 20-year history: at least half of its rows before 2021-07 and at least 30 MINE rows. That covers the 20-year marks plus the EDGE:* setups. Twins are collapsed. Prod-only atoms are reported descriptively, within 2021-07..2026.

**G: global first test (decides whether per-cell labels are allowed).**
- Compute every atom's regime contrast (regime mean minus the atom's mean) in 2004-12 and again in 2013-21.
- Take the Spearman ρ over all cells between the two windows.
- PASS if ρ > 0.05 and ρ beats 95 % of 200 shifted regime calendars.
- FAIL means regime routing does not replicate, and all per-cell results become descriptive only.

**Cells (atom × regime).**
- Test: pooled 2004-21 mean, day-clustered z, BH q ≤ 0.05 over all cells.
- BOOSTER or VETO requires:
  - |mean| ≥ 0.5;
  - the same sign in MINE and VERIFY;
  - ≥ 60 % of episodes with the same sign;
  - ≥ 150 days and ≥ 100 tickers.

**Descriptive.**
- The contrasts.
- HOLDOUT 2022-26.
- Prod-only atoms.
- A "today card" per atom.
- The MINE-best = VERIFY-best share (chance level is 1/3).

**Caveats.**
- The day-clustered SE ignores autocorrelation across days; the episode rule guards against that.
- EDGE fires end on 2021-09.
- Seven setups were already seen in REGIME_ANALOG and REGIME_SPLIT.
