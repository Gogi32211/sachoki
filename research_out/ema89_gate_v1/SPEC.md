# EMA89_GATE_V1 — sealed 2026-11-08

**Question.** When any signal fires, is it better to take it only when the close is above EMA89 (booster), compared with the same signal firing below EMA89?

**Data.** Analytics lake build 2026-11-07T15:59:15. A_book60 is the Book exit's excess vs date × price band × ATR quintile; eligible and matured rows only. EMA89 = ewm(span 89, adjust=False) of the close, bars ≤ t, first 178 bars of a chain excluded (`features.py`, no outcomes read).

**Signals.** 192 atoms (data/signals.json sha a4de0570af014780):
- **132 Superchart marks:** T/Z, L, VABS, ULT, FRI, B, F, G, CCI, PARA, CISD, RL/RH, VOL, DCOL, GOG, combo_sig.
- **60 hist Edge setups** (2004-21 only).
- **Excluded:** P/D EMA-cross families, because they define the EMA position.
- **Selection rule:** on MINE, ≤ 35 % of rows, ≥ 300 fire days, and ≥ 100 days with fires both above and below EMA89.

**Measure.**
- For each signal and day: g = mean A(fires above) − mean A(fires below).
- D1 = the day's mean over groups, where a group is a mark family or an Edge base setup.
- G = the same contrast over all eligible bars.
- D2 = D1 − G.

**Tests (k = 2, α = 0.025 one-sided).**
- H1: D1 > 0 (the gate improves signals).
- H2: D2 > 0 (it helps signals more than an average bar).

**First test.** If the median per-signal MINE delta is < +0.25, STOP both.

**Windows.** MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26. HOLDOUT counts in the bar, because the gate was not designed on it. Purge: 61 days.

**Bar.**
- **SUPPORTED:** mean ≥ +0.5, block bound > 0, MINE/VERIFY/HOLDOUT all > 0, ≥ 12/18 years, max year share ≤ 0.25, ≥ 200 days.
- **WEAK:** ≥ +0.3, day bound > 0, MINE and VERIFY > 0.
- Else **NULL**.

**Descriptive.**
- Per-signal table (BH q, HELPS / HURTS labels = forward candidates only).
- Age above EMA89 (1-5 / 6-20 / ≥ 21 bars) and distance (0-5 / 5-15 / > 15 %).
- Years, SPY regime, price bands, mean vs median.
- Fama-MacBeth with ret60 / RSI / band / ATR controls (± EMA200 position), plus power / MDE.
