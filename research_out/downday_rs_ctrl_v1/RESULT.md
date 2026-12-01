# DOWNDAY_RS_CTRL_V1 — DESCRIPTIVE control (2026-12-01)

Control for TV_IDEAS_V1's post-hoc finding (stock up ≥ 0.5 % while SPY & IWM ≤ −0.3 % lags 20 d). Control = bars on NON-down days with
the same 1-day market-excess (1-pp bin) × price band × ATR quintile. h20 vs market:

| | liquid raw | liquid ctrl | **liquid resid** | full raw | full ctrl | **full resid** (day mean ± se) | full yrs resid<0 |
|---|---|---|---|---|---|---|---|
| 2004-12 | −0.40 | −0.42 | **+0.02** | −0.34 | −0.23 | **−0.11** (−0.30 ± 0.09) | 7/9 |
| 2013-21 | −0.28 | −0.08 | **−0.20** | −0.42 | −0.25 | **−0.17** (−0.19 ± 0.11) | 6/9 |
| 2022-26 | +0.08 | +0.58 | **−0.50** | −0.59 | −0.19 | **−0.40** (−0.46 ± 0.12) | 4/5 |

- Most of the raw lag is the generic 1-day reversal (a +3 % excess day lags anyway): in 2004-12 liquid the control explains all of it.
- What is specific to the market-down day is small and grows over time (−0.1/−0.2 → −0.4/−0.5), larger in 2022-26. Heavy-volume
  subset is no stronger.
- All periods are now seen; a sealed backtest on liquid-500 would stop at MINE (+0.02). Usable knowledge = the known "don't chase a
  big up day" (1-day reversal), which works on any day.
