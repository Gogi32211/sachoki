# ROW_SCORE3_RAW — points from the stock's own RAW outcome by year (descriptive, 2026-11-29)

Rule: token +1 if the stock rose after it in ≥ 2/3 of 2004-21 years (+2: ≥ 14/18 and ≥ +1 %), −1/−2 mirrored; sequences only when more
extreme than their last token. Baseline: all bars rise in 11/18 (A), 10/18 (B), 11/18 (C) years. A: 214 tokens scored (212 positive),
63 sequences. Points from 2004-21 only.

Raw A20 (open t+1 → close t+20), top − bottom decile (equal-size deciles, ties random), score's own exit:
| score | 2022 | 2023 | 2024 | 2025 | 2026 | 2022-26 | 2004-21 (points era) | win bottom → top 22-26 |
|---|---|---|---|---|---|---|---|---|
| A | +2.37 | +1.17 | +2.73 | +2.38 | +3.35 | **+2.37** (−1.42 → +0.95) | +0.90 | 44 % → 52 % |
| B | +1.21 | +0.26 | +1.61 | +0.36 | +1.02 | +0.85 | +0.56 | 39 % → 44 % |
| C | +1.11 | −0.01 | +1.39 | +0.23 | +0.74 | +0.64 | +0.41 | 42 % → 46 % |

Audit (score A): no leak — entry delayed to open t+2 / t+3 / t+6 keeps +2.32 / +2.24 / +2.08. Broad — dropping any one of 67 rows
leaves +2.18…+2.33. Partly known state: corr with RSI −0.54, ret20 −0.43, volr +0.30; inside ATR×price cells +2.1, inside
ATR×price×ret60 +1.96; vs same day×price×ATR cell (A2) +1.19; factor-free (RS, momentum, reversal, drawdown, size, sector removed) +0.46
(04-21: +0.45 / +0.21). The first check (tied ranks) showed a −20 % 2022 bottom decile = 57 bars, replaced by equal deciles.
Status: descriptive; 2022-26 had been seen in earlier studies of single features, but these points were never fitted on it.
