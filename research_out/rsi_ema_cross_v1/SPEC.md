# RSI_EMA_CROSS_V1 — sealed 2026-12-01

**Origin.** User's Pine `pine/261201_RSI_DIV_MA.pine` (RSI14 + yellow EMA14 + fuchsia EMA34 of RSI): "can this become interesting?"
RSI vs its own MA was never tested (LEDGER grep). RSI-50 cross and its retest are a coin-flip (project_rsi50_cross_no_edge).

**Question.** Does RSI crossing its own EMA carry information beyond the RSI level it happens at?

| | arm (known at close t, entry next open) | side |
|---|---|---|
| H1 momentum-pullback reclaim | RSI crosses above E14, E34 ≥ 50, RSI was below E34 within the last 5 bars | + |
| H2 bottom turn | RSI first bar above both E14 and E34, RSI < 40 within the last 5 bars | + |
| H3 overbought cross-down | RSI crosses below E14 from ≥ 70 | − (veto) |

RSI14 = Wilder on Book21 frame closes per chain; E14/E34 = Pine-style EMA of RSI; warm-up: chain position ≥ 100.

**Base.** Cell-matched: arm M minus the mean M of non-arm eligible bars in the same RSI 5-pt bin × price band × ATR quintile (same universe, same window).
**Universe.** Primary = point-in-time liquid-500; full universe descriptive.
**First test.** MINE liquid-500 matched delta: H1/H2 < +0.19, H3 > −0.19 → that hypothesis STOPS.
**k = 3**, α = 0.05/3 one-sided, block bootstrap over event days (mean block 20).
**SUPPORTED** = |Δ| ≥ 0.19 on the claimed side (MINE ∪ VERIFY), block bound beyond 0, MINE, VERIFY **and HOLDOUT 2022-26** on the claimed side, ≥ 12/18 years, ≥ 200 days, ≥ 100 tickers. WEAK = ≥ 0.095 and day bound beyond 0 (or SUPPORTED except HOLDOUT). Else NULL.
**Decision.** H1/H2 SUPPORTED → Superchart chip after the user's ✅; H3 → ⛔ suppressor. Nothing automatic.
