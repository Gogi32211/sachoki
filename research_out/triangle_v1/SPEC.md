# TRIANGLE_V1 — sealed 2026-11-04 (Protocol v2.1)

**Question.** Do △ converging-trendline triangles (symmetric / ascending / descending, the Triangles tab detector) earn on
20 years of 1D bars?

**Events** (`features.py`, point-in-time research copy of `backend/ai_journal/triangles.py`, no outcomes):
- pivot at p exists from p + 3; touches / pierces only on pivots that exist at the event bar; no top-40 line cap
- **B** break bar: first close beyond a line after the last anchor a, a + 3 < b ≤ apex
- **F** forming: bar a + 3 (the last anchor becomes a pivot), no break yet, apex ahead
- **ACTIVE** span: F .. min(break, apex, a + ½ len) − 1
- parity: 95.2 % of the app detector's causally knowable breaks on 120 random tickers are found

**Hypotheses (k = 3, α = 0.05/3 one-sided, all boosters +)**
| | arm | measured |
|---|---|---|
| H1 | up-break of a triangle, 20-bar cooldown per ticker | mean A2 |
| H2 | forming entry (F), 20-bar cooldown | mean A2 |
| H3 | 🧊 Coil-Floor fire inside an ACTIVE triangle | A2 arm − A2 Coil-Floor fires outside triangles |

**First test.** MINE (2004-12) mean / delta < +0.25 → STOP. H3 also STOP if < 200 events or > 80 % of all Coil-Floor fires.

**Bar.** SUPPORTED = ≥ +0.5 pp, block bound > 0, MINE > 0 and VERIFY > 0, ≥ 12/18 years, max year share ≤ 0.25,
≥ 200 days, ≥ 100 tickers; WEAK = ≥ +0.3 and day bound > 0; else NULL. Windows MINE 2004-12, VERIFY 2013-21 (purged);
2022-26 descriptive.

**Descriptive.** down-break (veto reading), wedges, type, progress tercile, touches ≥ 8, break volume ≥ 1.5×, price bands
mean/median, HOLDOUT.
