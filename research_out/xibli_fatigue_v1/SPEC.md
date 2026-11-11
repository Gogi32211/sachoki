# XIBLI_FATIGUE_V1 — sealed 2026-11-11 (Protocol v3, k = 3)

Physics (XIBLI family, Timoshenko): **Miner's rule** — a support level fails from accumulated damage; **Basquin** m = 3 — damage per
visit grows with the cube of its depth; **endurance limit** — visits shallower than 0.25 ATR do no damage.

- Level S = causal 25-bar low (shift 3); visit = run of bars with low ≤ S × 1.03; amplitude = deepest (S×1.03 − low)/ATR in it.
- D = Σ (amp/0.25)³ over prior visits in 60 bars. Event = a new visit that holds (close > S, green, low ≥ 0.9 S), ≥ 1 prior visit.
- **H1 veto**: high-D minus low-D tercile (same tests stratum 2 / 3-4 / 5+, same cell) Book60 M ≤ −0.19.
- **H2 mechanism**: high-D level breaks (close < S − 3 % within 20 bars) ≥ 3 pp more often.
- **H3 buy**: ≥ 3 tests and low D beats the market ≥ +0.19.
- First tests: Spearman(D, tests) 0.445 < 0.8 (passed, feature-only); H1 MINE Δ > −0.19 / H2 MINE < +3 pp / H3 MINE < +0.19 → STOP.
- Windows MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26 (sign required). α 0.0167. Nothing changes in the Brain.
