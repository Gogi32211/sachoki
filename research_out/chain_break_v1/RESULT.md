# CHAIN_BREAK_V1 — RESULT: 1/3 WEAK, 2 NULL (first-test STOP)

Seal `d223dcd931413324` (commit e8ebda84). Run 2026-12-08 with `test.py d223dcd931413324` → RESULT.json, test.out.

| | MINE Δ (share) | VERIFY Δ | arm M (VERIFY) | block bound (α 0.0167) | iid bound | 2022-26 Δ (desc) | verdict |
|---|---|---|---|---|---|---|---|
| H1 1D chain ≥3 | +0.27 (0.32) | **+0.66** | +0.70 | −0.06 | +0.08 | **−0.52** | **WEAK** |
| H2 1D ↗ chain ≥3 | +0.09 (0.08) | +0.42 | +0.46 | −1.11 | −0.64 | +0.70 | NULL (STOP) |
| H3 1W chain ≥3 | **−0.55** (0.14) | −0.71 | +0.73 | −2.04 | −1.88 | −0.33 | NULL (STOP) |

Δ = mean market excess (Book60 raw − same-day mean) of the arm minus the same-TF up exits with n ≤ 2.

## H1 — descriptive (all post-hoc; none of it is a claim)
- **Years:** 14 of 18 positive in 2004-21.
- **Eras:**
  - 2004-07: +0.53
  - 2008-12: +0.10
  - 2013-17: +0.27
  - 2018-21: +1.16
  - 2022-26: −0.52. Every year from 2023 on is negative: −0.54, −0.16, −0.37, −3.31.
- **VERIFY arm vs base:**
  - Median M: +0.26 vs −0.65.
  - Win %: 57.1 vs 52.5.
  - A2 Δ: +0.49.
- **ATR-matched Δ:** +0.56. Without the arm's top-20 tickers: +0.52.
- **Bands:**
  - <21: −0.02
  - 21-89: +0.54
  - ≥89: +0.69
- **Chain length:** n = 3 +0.67 · n = 4 +0.48 · n ≥ 5 +0.16. More links is not better.
- **Chain trend:**
  - Flat: +0.79
  - ↗: +0.28. This is why H2 stopped.
  - ↘: −0.15
- **Box height terciles:** low −0.01 · mid +0.37 · high +1.17.

## H3 — the 1W chain break is *worse* than a plain 1W box break
All 5 eras are negative: −0.95, −0.11, −0.74, −0.73, −0.33. The arm itself still beats the market (VERIFY M +0.73), but plain 1W ▭↑ exits beat it more (+1.44). This is post-hoc. It could only become a new sealed veto test, and it is weak as a veto because the arm is still above the market.

## Reading
- The 1D chain break did better than a plain 1D box break in 2004-21.
- The difference is not significant once days are bootstrapped in blocks.
- It reversed in 2022-26, the only period the ⛓ rule and the app have lived in.
- No live change. The ⛓ chips stay a reading and search layer.
