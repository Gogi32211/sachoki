# HEDGE_V1 — sealed 2026-11-24 (user "ki, daaluqe da daiwye")

Shorting single stocks is closed (random short −3.5 %/trade, 0/29 signals, SHORT_BOOK_V1 0/5, breakdown and sector-ETF shorts 0/3).
This asks the other question: keep the long Edge book, and when SPY < EMA200 short SPY against it, sized to the book's own beta.

- Engine: REGIME_EXPO_V1 verbatim (10 equal slots, Edge stream, Book exit, 15 bp). Hedge = overlay on the daily account return.
- Hedge: decided at the close of t−1, traded at the open of t; notional = rolling 120-day account beta (clip 0-1.5); 2 bp per turnover, 0.3 %/yr borrow.
- Arms: BASE · VT (vol-target, current best) · HEDGE. Descriptive: HEDGE_ALWAYS, VT_HEDGE, 2022-26 prod.
- First test: book minus beta × SPY on MINE risk-off days ≤ 0 → STOP.
- H1 (k=1): HEDGE vs VT. BETTER = both MINE and VERIFY: ≥ 40/50 runs Sharpe better, median ΔSharpe ≥ +0.10, maxDD not worse. WORSE = ≥ 40/50 worse both. Else NO_CLEAR_DIFFERENCE.
- Prior seen: BASE / VT numbers from REGIME_EXPO_V1; the hedge arms were never computed.
