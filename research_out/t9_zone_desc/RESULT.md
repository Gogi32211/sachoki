# T9_ZONE_DESC — T9 inside an accumulation zone, 20 years (descriptive, not sealed)

User 2026-11-28, from AMD 1D 2026-03-16 / 03-31: T9 in the Feb–Mar zone started the rise. The AMD case table (17 T9 bars) suggested that winners had a tight range after Z-absorption, L34 on the bar, RSI 40-55 and △1H, and that losers had 4H ▲ with a strong BUY.

**Universe:** liquid-500, point in time.

**Measure:** M20 = h20 minus the same-day L500 mean, averaged per day. Brackets are the 95 % day-bootstrap interval. A2 = ATR-matched excess (base A2 +0.18 / +0.57).

## Result: T9 adds nothing to the zone; the AMD picture does not generalise

| arm | 2004-21 day-mean | yrs + | 2022-26 | note |
|---|---|---|---|---|
| T9 (all) | −0.15 [−0.28, −0.02] | 10/18 | +0.02 | T9 alone ≈ 0 / slightly negative |
| ACC zone without T9 | +0.04 | 11/18 | −0.06 | |
| T9 ∧ ACC | −0.04 | 8/18 | −0.25 | **T9 adds nothing to the zone** |
| T9 ∧ ACC2 vs ACC2 ∧ ¬T9 | +0.06 vs −0.01 | 10/18 | −0.23 vs −0.19 | noise |
| T9 outside the zone | −0.41 [−0.70, −0.10] | 9/18 | +0.28 | the zone shields T9, not the other way round |
| T9 ∧ Z-run (≥ 2 Z in 4 bars before) | −0.17 | 11/18 | −0.15 | 0 |
| T9 ∧ L34 vs T9 ∧ ¬L34 | −0.10 vs −0.20 | 11/18 | −0.18 vs +0.12 | reverses in 2022-26 |
| T9 ∧ 4H▲ vs T9 ∧ ¬4H▲ | −0.19 vs −0.14 | 9/18 | −0.32 vs −0.01 | no warning |
| T9 ∧ △1H vs T9 ∧ ¬△1H | +0.03 vs −0.18 | 11/18 | +0.06 vs −0.04 | small; △1H alone +0.02 |
| T9 ∧ BUY🟢 | **−1.08 [−1.85, −0.45]** | 3/18 | −0.22 | A2 +0.10, so ATR-cell driven |
| BUY🟢 ∧ ¬T9 (control, post-hoc) | −0.41 [−0.63, −0.19] | 7/18 | +0.20 | BUY🟢 itself lags in 2004-21 |
| AMD-like: T9 ∧ ACC2 ∧ Zrun ∧ L34 ∧ RSI 40-55 ∧ ¬4H▲ | +0.21 [−0.04, +0.45] | 11/18 | −0.21 | median +0.12, top-10 tickers removed +0.04 |
| zone-only twin of AMD-like (no T9) | +0.03 | 12/18 | −0.03 | |

## Notes

- **AMD-like combination.** n = 3599 events, 1776 days, 869 tickers. It is post-hoc: picked from one ticker's 17 bars. It is not significant and turns negative in 2022-26. Removing the top-10 tickers leaves +0.04.
- **T9 ∧ BUY🟢.** The raw −1.08 almost vanishes when ATR-matched (A2 +0.10). BUY🟢 fires on high-volatility oversold names whose cell lags anyway. This is not a T9-specific veto. The BUY🟢 lag in 2004-21 is a separate observation; it was positive in 2022-26.
- **Price bands.** T9 is positive only below $21 (+0.6, the same as the base). It is ≤ 0 at $21-89 and at ≥ $89.
