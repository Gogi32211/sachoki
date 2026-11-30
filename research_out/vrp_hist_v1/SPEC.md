# VRP_HIST_V1 — does the ⚖️ VRP state mean anything historically? (sealed 2026-11-30)

**VRP.** VRP = ATM IV ÷ (ATR% × √252).
- IV is the Black-Scholes IV of the traded ATM call, from options_flow_v1 features (EOD prices, 500 underlyings).
- It is joined to the lake on (sym, d).
- **Window: 2024-11-01 → 2026-07-20**, strictly before the sealed GEX_FWD_V1 window.

**States.**

| State | VRP |
|---|---|
| COMPLACENT | ≤ 0.65 |
| BALANCED | between 0.65 and 1.35 |
| EVENT-PRICED | ≥ 1.35 |

Pre-registered fallback: if COMPLACENT or EVENT-PRICED holds less than 3 % or more than 50 % of rows, the states switch to same-day quintiles.

**Contrast.**
- All contrasts are inside the universe, against BALANCED, in day × ATR-quintile cells.
- Daily series: days are equally weighted.

**Tests.** k = 3, α 0.05/3. MINE = 2024-11 → 2025-09 (purged); VERIFY = 2025-10 → 2026-07.

| Test | Question | Bar |
|---|---|---|
| H1 (mechanism) | Does vol expand after COMPLACENT? VOLX = ATR% at t+20 ÷ ATR% at t − 1 | ≥ +10 pp, bound > 0, both halves positive. A FAIL stops H2. |
| H2 | COMPLACENT → h20 return, side taken from MINE, α/2 | see below |
| H3 | EVENT-PRICED → h20 return, veto side | see below |

**Bar for H2 / H3.** **FORWARD_CANDIDATE** = |Δ| ≥ 0.19 on the claimed side, block bound beyond 0, both halves on that side, ≥ 200 days and ≥ 100 tickers. WEAK = ≥ 0.095 with the day bound beyond 0. Otherwise NULL.

**Contract warns, answered.**
- 2024 is thin; it is kept in MINE.
- The universe is a survivor set, so every contrast is inside it.
- Rows where the parity spot and the lake close disagree (basis seams) are dropped.
