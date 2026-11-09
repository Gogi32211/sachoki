# EMA34_89_V1 — sealed 2026-11-09

EMA34 × EMA89 interaction, first bar of each moment, Book60 market-excess M, k = 4, α = 0.0125:
- **H1 golden cross (+):** e34 crosses above e89.
- **H2 dip into the band (+):** e34 > e89 and close falls between e89 and e34 (first bar).
- **H3 EMA89 touch-and-reclaim (+):** e34 > e89, low < e89, close > e89 (first bar).
- **H4 death cross (veto −):** e34 crosses below e89.

**First test.** side × MINE 2004-12 M < +0.10 → STOP.
**Control.** Same day × band × ATR quintile × 60-day-return quintile, bars without that event on t-10..t (trend vs trend).
**Bar.** verdict_v3 SUPPORTED on its side (2004-21) + both halves on side + side·Δ ≥ +0.10 in MINE and VERIFY → SUPPORTED;
without the control → TREND_NOT_LINES; else WEAK / NULL. 2022-26 descriptive.
**Seen before:** EMA89_GATE_V1 (era momentum factor), FURIE_STACK eA (partly overlaps H2). Prior: H1 ≈ 0, H3 best chance.
