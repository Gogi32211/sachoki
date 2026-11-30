# HIDDEN_DIV_V1 — hidden RSI / CCI divergence at confirmed pivots (sealed 2026-12-01)

**Origin.** The user's SNDK screenshot (03-06 → 03-30): price made a higher low (65.83 → 69.82) while RSI made a lower one (43.9 → 42.2).
- Regular divergence was already tested (RSI_CCI_DIV_V1, 0/6; LL divergence is worse than none).
- Hidden divergence has never been tested.

**Pivots and data.**
- Pivots: Williams 3-3 swing_type_3 from the stitched DB, with rsi_14 and cci_20 as in RSI_CCI_DIV_V1.
- The event bar is the confirmation bar, 3 rows after the pivot, so nothing after it is used.
- Events are joined to Book21 on (sym, date) with a shape check.

**Arms.**

| Test | Arm | Base | Side |
|---|---|---|---|
| H1 | HL pivot ∧ RSI below the previous low pivot | HL without it | + |
| H2 | HL pivot ∧ CCI below the previous low pivot | HL without it | + |
| H3 | H1 ∧ UPTREND (close > EMA50 and EMA50 rising over 5 bars) | HL without ∧ UPTREND | + |
| H4 | LH pivot ∧ RSI above the previous high pivot | LH without it | − (veto) |

**Measure.**
- Book21 exit, market-excess M2 (Protocol v3).
- k = 4, α 0.05/4.
- Block bootstrap of the difference: days, mean block 20.

**First test.**
- MINE H1 Δ < +0.19 → H1, H2 and H3 are NULL.
- H4 is independent of this.

**Bar.**
- **SUPPORTED:** Δ ≥ 0.19 on the claimed side, block bound beyond 0, MINE and VERIFY on the side, ≥ 200 days and ≥ 100 tickers.
- **WEAK:** Δ ≥ 0.095 with the day bound beyond 0.
- **NULL:** anything else.

**Windows and decision.**
- MINE 2004-12 and VERIFY 2013-21 decide; HOLDOUT 2022-26 is descriptive.
- SUPPORTED → a chip on the 📐 row, after the user's ✅. Nothing changes automatically.
