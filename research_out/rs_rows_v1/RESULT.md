# RS_ROWS_V1 — 0/2 STOP by the first test (seal d01a81a29fbd0fe8)

Same mark, same date, RS-intact bars − non-RS bars (Book21 A2), all COOCCUR_V3 Superchart marks on liquid prod bars 2021-07..2026,
matrix rebuilt with (ticker, d) keys (build.py). Placebo = RS shuffled within each date (100x): ≈ 0 in both windows.

| window | eligible marks | pooled mark mean | marks > 0 | placebo pooled p50 / p97.5 | verdict |
|---|---|---|---|---|---|
| MINE 2021-23 | 1,407 | **+0.19** (first test needs +0.25) | 64.6 % | −0.00 / +0.09 | STOP |
| VERIFY 2024-26 | 1,469 | **+1.75** | **98.6 %** | +0.01 / +0.09 | (STOP) |

By year (pooled mark mean): **2021 −1.87 · 2022 −0.10** · 2023 +0.91 · 2024 +1.54 · **2025 +2.76** · 2026 +0.34.

- RS is not a property of the rows: in a given year almost every row gets the same RS effect (2024-26: 98.6 % of 1,469 marks
  positive, family means +0.8 … +2.5), and which rows benefit more is not stable between the halves (cross-mark r of MINE vs VERIFY
  0.17). It is the RS / momentum FACTOR of the period, applied to every signal at once.
- The factor flips with the market: 2021 −1.87 (and on 20 years 2008-10, 2016 — RS_OTHER_V1, RS_DR part A), strongly positive
  2023-25, fading in 2026 (+0.34). Same as the known dip-vs-momentum flip 2021-23 → 2024-26 (project_regime_timing).
- Only one mark is reliably hurt by RS (q < 0.05, both halves < 0): ACC-exit BO_LATE (−2.4 / −3.4). 900 of 1,604 marks pass
  q < 0.05 with both halves > 0 — this count is the 2024-26 factor, not 900 independent findings.
- Consequence for the live 🏆🕐 RS/DR ×0.5 gate: it is a bet that the RS factor stays positive. It paid +1.5..+2.8 in 2024-25,
  is weakening in 2026, and cost −1.9 in 2021. Nothing new is wired.
