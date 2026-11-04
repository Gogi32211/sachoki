# WICK_WP_CTX_V1 — sealed 2026-11-04 (Protocol v2.1)

**Question.** (user, after WICK_WP_WC_V1 0/4) WP↑ matters together with other signals — reversal, start of a move out of a
flat, retest. Does WP↑ ADD to the same signal / context without it?

**Hypotheses (k = 6, α = 0.05/6 one-sided).** WP↑ = app's `wick_engine.compute_wick`.
| | arm | control |
|---|---|---|
| H1 | 🧊 Coil-Floor fire + WP↑ on the fire bar or the bar before | Coil-Floor fires without |
| H2 | 🔁 Zone-Retest fire + WP↑ (same) | Zone-Retest fires without |
| H3 | Washout fire + WP↑ (same) | Washout fires without |
| H4 | WP↑ whose pair made a fresh 20-bar low (reversal) | such bars without WP↑ |
| H5 | WP↑ right after a 20-bar base ≤ 3 ATR (flat exit) | such bars without WP↑ |
| H6 | WP↑ on a pull-back to a level broken 2-10 bars ago (high of t-30..t-11) that holds (retest) | such bars without WP↑ |

H4-H6 arms: 20-bar cooldown per ticker. **Measure** PC = A2 − same-date mean A2 of the control.

**First test.** MINE PC < +0.25 → STOP. **Bar.** verdict_v2 on PC (≥ +0.5, block bound, MINE & VERIFY > 0,
≥ 12/18 years, max year share ≤ 0.25, ≥ 200 days, ≥ 100 tickers; WEAK ≥ +0.3 & day bound). HOLDOUT 2022-26 descriptive.
