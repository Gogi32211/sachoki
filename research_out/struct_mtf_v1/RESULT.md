# STRUCT_MTF_V1 — RESULT: 0/2 NULL (both hypotheses stopped at the sealed first test)

Seal `1f570c5630f42a3a` (spec commit after ec0ca5a5). 1D 🧩↑ up-break marks on liquid-500 days: 92,118 (MINE 35,693 · VERIFY 36,354 · DESC 18,057).
M = Book60 raw − same-day mean of all eligible bars. Δ = M(confirmed) − M(not confirmed), known events only.

| test | confirmed share (MINE) | Δ MINE | Δ VERIFY | block bound (α 0.025) | years + | verdict |
|---|---|---|---|---|---|---|
| H1 · 1H STRUCT up break on t or t−1 | 0.767 | **+0.07** | −0.34 | −0.76 | 11/23 | NULL — STOP (MINE Δ < +0.25) |
| H2 · 15m STRUCT up break on t or t−1 | **0.983** | +0.31 | +0.50 | −0.69 | 15/23 | NULL — STOP (confirmed share > 0.80) |

## Notes
- **The 1D mark itself ≈ market:** M −0.19 (median −1.27) in 2004-12, +0.45 in 2013-21, +0.70 in 2022-26 (descriptive). Same as the
  1D STRUCT prior.
- **H1 (1H confirm) adds nothing.** MINE +0.07, VERIFY reversed (−0.34; A2 −0.33). Eras: 2004-07 +0.17 · 2008-12 −0.01 · 2013-17 −0.10 ·
  2018-21 −0.67 · 2022-26 +0.05. Inside ATR quintiles the ATR-matched Δ is −0.30 (worst in q4 −0.91); price bands <21 −1.00, 21-89 −0.20,
  ≥89 +0.35. Structural-only intraday confirm (▭/△, not ╲) is no better (VERIFY −0.33 vs unconfirmed).
- **H2 (15m confirm) has no contrast:** a 15m up break somewhere in two sessions happens on 98 % of 1D marks (known from the features
  before the seal). The 2 % without one (616 MINE / 669 VERIFY events) did worse (+0.31 / +0.50 gap), but the bound is −0.69 and iid
  −0.67: noise at this size. **Post-hoc only** — a "no 15m up break in two days" veto of 2 % of marks would need its own sealed test, and
  at ~70 events a year it cannot carry one with power.
- **Both 1H and 15m vs neither:** −0.15 MINE · −0.32 VERIFY · +0.03 DESC — confirmation on both timeframes is, if anything, slightly
  worse than none.
- Post-hoc (descriptive, not a finding): in H1 the 1D marks with ▭/△ involved show Δ +0.24 and ╲-only −0.58. Not tested; the pooled
  1D ▭/△ breaks already failed as SHELF_BREAK_V1 / TRIANGLE_V1.

## Decision
Nothing changes. MTF STRUCT is closed: the 🧩 STRUCT row stays a reading layer on 1D, and no 1H/15m confirm tag is proposed.
