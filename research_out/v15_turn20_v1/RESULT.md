# V15_TURN20_V1 — result (SPEC 6f9cfcf · one run 2026-10-29) — **6 / 16 PASS**

The turn is a 3-3 pivot, low or high. The base rate is 18.6 % of liquid days (MINE 4.83 M, VERIFY 5.28 M bars; HOLDOUT 18.95 %).
In-cell lift = O/E within the daily-bar shape cell (close position × range/ATR × volume ratio × gap, 375 cells per window). It decides.

| flag | days | raw lift M / V | **in-cell M / V** | HOLDOUT | years > 1 | +location (V) | low / high (V) |
|---|---|---|---|---|---|---|---|
| 🟦 blue | 0.9 % | ×1.64 / ×1.76 | **×1.28 / ×1.29** | ×1.27 | 18/18 | ×1.13 | ×1.18 / ×1.39 |
| 🩵 rel-blue | 2.7 % | ×1.41 / ×1.50 | **×1.21 / ×1.22** | ×1.21 | 18/18 | ×1.11 | ×1.14 / ×1.31 |
| Δu ≤ −1.1 | 6.6 % | ×1.29 / ×1.35 | **×1.17 / ×1.18** | ×1.16 | 18/18 | ×1.08 | ×1.11 / ×1.24 |
| O ≥ 3.4 | 12 % | ×1.26 / ×1.26 | **×1.15 / ×1.15** | ×1.15 | 18/18 | ×1.07 | ×1.08 / ×1.22 |
| ΔO ≥ 0.7 | 12 % | ×1.23 / ×1.22 | **×1.14 / ×1.14** | ×1.13 | 18/18 | ×1.06 | ×1.08 / ×1.19 |
| C ≤ 1.2 | 2.6 % | ×1.16 / ×1.18 | **×1.11 / ×1.12** | ×1.12 | 18/18 | ×1.07 | ×1.01 / ×1.22 |
| 🟪 purple | 15 % | ×1.14 / ×1.19 | ×1.08 / ×1.09 (FAIL, < 1.10) | ×1.10 | 18/18 | ×1.05 | ×1.04 / ×1.14 |
| Δ ≥ 2.7 | 5.8 % | ×1.09 / ×1.15 | ×1.07 / ×1.09 (FAIL) | ×1.11 | 18/18 | ×1.08 | |
| 🟨 gold | 5.8 % | ×1.01 / ×1.11 | ×1.00 / ×1.06 (FAIL) | ×1.07 | 13/18 | ×1.02 | |
| M ≥ 4.9 | 10 % | ×1.02 / ×1.03 | ×1.03 (FAIL) | | 18/18 | | |

Every opposite tail is below 1 (an "ordinary day" marker): O ≤ 0.6 ×0.94, C ≥ 5.5 ×0.95, Δ ≤ −2.6 ×0.95, Δu ≥ 4.1 ×0.93, M ≤ 2.0 ×0.98, ΔO ≤ −3.7 ×0.99.

## Reading
- **Yes, the 15m colours mark turn bars beyond the daily bar.** The ranking is 🟦 > 🩵 > Δu-low > O-high > ΔO-high > C-low.
- The lift is the same in all three eras (2004-12, 2013-21, 2022-26) and in every one of the 18 years.
- About half of the raw lift is the daily bar shape. Adding the bar's location (where it sits in its 20-day range, new 10-day low / high) halves the rest (🟦 ×1.13).
- **Mostly tops.** Each flag lifts pivot HIGHS more than pivot LOWS (🟦 ×1.39 vs ×1.18).
- 🟪 (×1.08-1.09) and 🟨 (≤ ×1.06) do not reach the bar. M alone carries nothing.
- **Versus STATE_LEVEL_FAIR V15** ("15m adds ≈0"): that was a whole-sample AUC increment over a rich daily model. These flags fire on 1-12 % of days, so a ×1.2-1.3 lift on a few % of days barely moves a global AUC. Both results hold.
- **Turn ≠ direction / return:** V15_DU / V15_DIGITS showed no return edge.
