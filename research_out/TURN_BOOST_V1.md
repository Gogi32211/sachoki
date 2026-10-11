# TURN_BOOST_V1 — what sharpens 🔄 TURN% · 2026-10-11 · spec `68c6cd3b8a73a6e8` (TURN_BOOST_V1_spec.json)

**Question.** Does any existing signal family make TURN% a better forecast of a 3-bar turn point (pivot
high or low at t)? It is a turn chance only, never a direction.

**Design.**
- Base: TURN_PCT_V1 fitted on MINE only.
- Control: the same model recalibrated (logit + side + location quintile).
- Each family: control + its categories crossed with the location side (new 10-day high / low / both / neither).
- Fit on MINE 2021-08..2023-12; VERIFY 2024-01..2026-09, read once.
- k=6, Bonferroni, day-clustered CI.

## VERIFY (Brier improvement over the control, ×10⁻⁴)

| family | dBrier | CI (99.17 %) | 2024 / 2025 / 2026 | $21-89 | cal err pp | top decile | verdict |
|---|---:|---|---|---:|---:|---:|---|
| F1 ⟲ROW | 12.1 | 7.8..17.2 | 16.5 / 11.0 / 8.9 | 12.7 | **1.91** | 48.5 | FAIL (calibration) |
| **F2 bar anatomy** | **103.9** | 92.8..116.7 | 115.7 / 102.1 / 93.9 | 104.4 | 0.83 | 58.5 | PASS |
| F3 volume / VOL7 / L34-L46 | 20.1 | 16.4..24.0 | 23.6 / 19.1 / 17.9 | 20.0 | **1.70** | 49.8 | FAIL (calibration) |
| F4 RSI / RSI2 / CCI | 38.4 | 33.1..44.0 | 41.9 / 36.2 / 37.4 | 38.9 | 1.37 | 53.6 | PASS |
| F5 1H / 4H at the close | 53.5 | 45.4..61.8 | 60.7 / 53.3 / 46.4 | 54.3 | 1.20 | 54.1 | PASS |
| F6 TURN·58 / TOP·58 / CONF / BUY / UV3 | 14.0 | 9.2..19.1 | 18.8 / 12.8 / 10.5 | 14.8 | 1.00 | 49.4 | PASS |
| **Stage 2 (F2+F4+F5+F6)** | **118.6** | 110.3..128.6 | 132.4 / 116.5 / 106.9 | 119.0 | 0.77 | **58.7** | PASS |

For scale: TURN_PCT_V1 itself added 8.5 over location only. The top decile of TURN% turned 46.9 %; the base rate was 19.9 %.

## Audit of the F2 magnitude (after the read, descriptive)

It is close position × side. On VERIFY:
- New 10-day high closing in the bottom fifth of its range → pivot 59 %; closing in the top fifth → 15 %.
- New 10-day low closing in the top fifth → 62 %; closing in the bottom fifth → 18 %.

Range/ATR is second. It is partly definitional (far extremes are hard to exceed within 3 bars), but it is known at the close.

Drop-one: without clv 85, without range 70; every other anatomy feature is below 1.

## Shipped

**F2+F4+F5 as 🔄+ TURN%+**, the user's choice after the read. Descriptive comparison:

| combination | dBrier | top decile |
|---|---:|---:|
| F2+F4+F5 | 118.0 | 58.7 |
| F2+F4 | 113.0 | — |
| Stage 2 (adds F6) | 118.6 | — |

F6 adds 0.6 and needs TURN·58 history and MINE CONF cells live. F2+F4+F5 passes all five checks on its own.

- Refit on 2021-08..2026-09 → `backend/data/turn_plus_model.json`. In sample the predicted deciles run 3.8 … 58.9 against 3.7 … 59.0 observed.
- One implementation, `backend/turn_pct.py` (`plus_features` / `turn_plus`).
- Parity:
  - features vs research 100 %;
  - module = sklearn;
  - live Superchart = store 900/900;
  - Ultra = store.

**It is still a turn chance, not a direction.** Turn identification has never been a return edge in this app.
