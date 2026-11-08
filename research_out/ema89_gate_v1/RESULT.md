# EMA89_GATE_V1 — 0/2 NULL (first-test STOP)

Seal df7d0d780e88d7ad (spec commit 2db04cf). Lake build 2026-11-07. 192 signals in 38 groups. A_book60 day-level contrast: fires above EMA89 minus the same signal's fires below EMA89.

**First test.** The median per-signal MINE delta is **−0.14** (< +0.25), so both hypotheses STOP. Only 35 % of signals are positive in MINE.

| | pooled 04-21 | MINE 04-12 | VERIFY 13-21 | HOLDOUT 22-26 | block bound | yrs + | verdict |
|---|---|---|---|---|---|---|---|
| H1 gate on signals (D1) | +0.26 | −0.23 | +0.73 | +0.55 | −0.06 | 10/18 | NULL |
| H2 beyond the same gate on any bar (D2) | +0.06 | +0.13 | −0.01 | +0.13 | −0.06 | 10/18 | NULL |
| any eligible bar above vs below (G) | +0.20 | −0.36 | +0.74 | +0.43 | — | — | — |

**Notes.**
- **What the gate measures.** The effect is the market-wide "above EMA89" factor. It flips by era (2004-12 below was better, 2013-26 above was better) and by SPY regime: SPY↑ +0.35 / +0.90, SPY↓ −1.28 / −0.83. Example years: 2009 −2.5, 2020 +2.7, 2022 −0.5.
- **Signal-specific part ≈ 0.** D2 is +0.06, which is what H2 isolates.
- **Splits are era-driven.** Marks-only +0.44 and Edge-only +0.01. Age and distance above EMA89 give a mild dose-response (1-5 bars +0.13 → ≥21 +0.33; >15 % +0.53), but every split is negative in MINE.
- **Fama-MacBeth** (ret60 / RSI / band / ATR controls): b +0.42 overall (MINE +0.09, VERIFY +0.58, HOLDOUT +0.73). Adding EMA200 position gives +0.26, with HOLDOUT −0.05. So EMA89 adds nothing in 2022-26 once EMA200 is known.
- **Per-signal (descriptive).** 20 signals are labelled HELPS and 0 HURTS (161/192 have a positive pooled delta). For most of them the above-EMA89 fires are ≈ 0 and the below fires are negative, so the gate acts as a veto of below-EMA89 fires, not a booster. The exceptions with positive above-fires are sig_cisd_cplus +0.81, sig_cisd_mpm +0.69, EDGE:D+L1 +0.51, EDGE:G3→G3→RL +0.34 and sig_dd_up_red +0.30. Medians are negative everywhere. These are forward candidates only.
- **Gate hurts most** on the dip / RS reversal Edge setups: 📐RSI-Div🏆RS deep −1.45, 🎯Cluster🧱OB −1.32, G3→G3🕐DR −0.94, 🔄DualReclaim🏆RS −0.80. This matches "trend gates hurt reversal setups".
- **Power.** The pooled MDE is ≈ 0.55 pp at 4,293 days, so a +0.5 signal-specific effect would have been visible.
