# HEDGE_V1 — STOP (first test) · 0/1

Seal 37fafe0f69395d28 · run 2026-11-24 · REGIME_EXPO_V1 engine, 2,203,508 hist Edge candidates, 50 paired runs, 2004-21; prod 2022-26 descriptive.

**First test STOP:** the book's return minus beta × SPY on risk-off days (SPY < EMA200 at t−1) is **−13.3 %/yr on MINE** (627 days) and −30.9 %/yr on VERIFY (230 days); median beta 0.99. In a bear regime the Edge book loses MORE than its beta, so a SPY short keeps that negative alpha and only removes the market part.

| arm (median of 50) | MINE Sharpe | maxDD | CAGR | VERIFY Sharpe | maxDD | CAGR | 2022-26 Sharpe |
|---|---|---|---|---|---|---|---|
| BASE (10 slots) | 0.10 | −67 | −0.6 | 0.24 | −50 | 2.7 | 0.47 |
| VT (vol-target) | **0.22** | **−43** | **2.4** | **0.41** | **−32** | **5.5** | 0.34 |
| HEDGE (β-short SPY when risk-off) | −0.09 | −50 | −2.9 | 0.02 | −52 | −1.0 | 0.33 |
| HEDGE_ALWAYS | −0.30 | −47 | −4.4 | −0.80 | −64 | −9.8 | −0.08 |
| VT + HEDGE | 0.08 | −35 | 0.1 | 0.23 | −39 | 2.4 | 0.21 |

- H1 HEDGE vs VT: Sharpe worse in **50/50** runs in both windows (ΔSharpe −0.37 / −0.45, maxDD −9 / −21 pp). HEDGE is also worse than no hedge (0/50 better).
- Crises: 2008 BASE −50 → HEDGE −28 → VT −22 → VT+HEDGE −1; COVID HEDGE −32 vs BASE −28 (the hedge was off at the drop and on into the V-rebound); 2020 HEDGE −8 vs VT +15.
- Post-hoc (descriptive): HEDGE_ALWAYS = the book's alpha over its beta is negative in every era (VERIFY −9.8 %/yr) — the 20-year Edge book is a high-beta long, consistent with the 20-y retest (book_equal +2.4 %/yr vs SPY).
- Reproduction note: VT VERIFY Sharpe 0.41 here vs 0.36 in REGIME_EXPO_V1 (11-05; lake rebuilt since); BASE 0.24 vs 0.23. Direction identical, does not touch the verdict.
- Decision: none. Shorting stays closed from a third angle (signal shorts, ETF shorts, index hedge). Exposure reduction (VT, 🌡 shadow + VOLTGT_FWD 2028-02-07) remains the only supported bear-market tool.
