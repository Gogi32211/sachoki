# REGIME_ALL_V1 — G FAIL: regime routing does not replicate (seal a206c4c093ac0da3)

**Verdict.** Across 403 20-year signals, the regime ranking measured in 2004-12 does **not** repeat in 2013-21.
- Spearman ρ of the regime contrasts is **0.026**. 200 shifted calendars give a median of 0.029 and a 95th percentile of 0.165, so placebo p = 0.51.
- The 2004-12 best regime is also the 2013-21 best in **29 %** of signals. Chance is 33 %.

**Consequence.** Every per-cell result is **descriptive**, under the pre-registered rule. "Which regime suits which signal" is mostly noise and cannot be used for selection.

**Per-cell (descriptive).**
- 1,256 cells. 293 pass BH; 66 would also pass the replication rules: 41 boosters and 25 vetoes.
- Most of those 66 are **general** edges that show up in several regimes, or cells whose regime contrast is small.
  - Coil-Floor (BROAD +0.77, ANALOG +0.97, contrast ≤ +0.4) and RTB-Base🕐DR (all 3 regimes) are general.
  - 🏆RS gates are general: QZ-Capit🏆RS, RTB-Base🏆RS, Washout🏆RS.
- **Today-like (ANALOG) cells consistent in both windows:**
  - boosters: 🎯T1-RS-Dip +1.60 (MINE +1.89 / VERIFY +1.44); 🎬StopVol-Confirm +1.41; StopVol-Deep +1.87; 🎯T3-RS-Dip +1.26; Coil-Floor +0.97; RTB-Base🏆RS +0.88; Washout🏆RS +0.90; QZ-Capit🏛️BOS +1.15;
  - vetoes: D+L1 family −0.78 / −0.86 / −0.99 (17-18 of 21-22 episodes).
- **Suspect, needs a magnitude audit:** PHYS:S0, l_sig:FUCHSIA_RL and wyc_phase:NEUTRAL show +3..+4 pp in every regime but are negative in 2022-26. They are near-identical rows, likely a hist-definition artefact. GOG2 has n 209.
- **two_era atoms** (the definition differs between hist and prod): wyc_phase:MKDN, PHYS:S3D, sig_cisd_*, U/DN:U9, U/DN:DN7.

**Lesson.**
- Regime effects exist for single setups seen before: Washout / G3 in stress, D+L1 in calm markets.
- They do **not** generalise into a rule that selects signals by regime.
- What survives across regimes is what survived the 20-year retest: 🏆RS, 🕐DR, Coil-Floor and the RS-dip setups.

Files: REGIME_CARDS_today_ANALOG.csv, REGIME_CARDS_all_cells.csv, REGIME_CARDS_prod_only_2021_26.csv, data/cells.parquet.

**Post-result data fix (2026-11-07, commit after b0981e6).** The atom store now has a warm-up floor: no mark fires on a chain's first 20 bars. The suspect +3 atoms were the first bars of new listings.
- Rebuilt store 2026-11-07T15:59:15.
- PHYS:S0 is now −1.41, FUCHSIA_RL −2.62, wyc NEUTRAL −2.64 and GOG2 −2.43.
- The sealed run used the earlier build. The G verdict does not depend on these few atoms, and their per-cell rows in the CSVs are void.
