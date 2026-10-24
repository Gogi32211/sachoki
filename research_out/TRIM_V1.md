# TRIM_V1 — react to ⚡ (+30 % in ≤ 10 days) while a position is open? (2026-10-24)

Spec sealed `7c87f67f3ce2c803`, k = 2, CI level 97.5 %. Research only.
- **Trades:** book trades on all 612,316 Edge fires.
- **Affected:** ⚡ fired during the hold on **5,056 trades (0.83 %)**. These are the big winners: book mean on them is **+48.9 %**, win rate 84 %.

| variant | MINE | VERIFY (97.5 % CI) | 2024 / 2025 / 2026 | verdict |
|---|---|---|---|---|
| A1 sell everything at the next open after ⚡ | +7.29 | −0.55 [−3.16, +1.77] | +3.68 / +0.70 / −5.09 | FAIL |
| A2 halve the trail from ⚡ on (clip 6×ATR%, 8-30 %) | +2.09 | +0.96 [−0.23, +2.16] | +1.03 / +2.10 / −0.23 | FAIL (CI just spans 0) |

**On the affected trades (VERIFY):**

| | book | sell at ⚡ | halve the trail |
|---|---|---|---|
| mean | +48.9 % | +48.4 % | +49.9 % |
| win rate | 84 % | **99.7 %** | 92 % |

**Placebo (the same reaction on 🌱 slow runs, VERIFY):** selling −5.23 [−6.61, −3.77]; tightening −0.82 [−1.14, −0.52]. Reacting to a *trend* clearly hurts.

## Reading
- **No mean gain.** Neither reaction beats holding on the book exit with confidence, and 2026 goes against both.
- **The trade-off is risk.**
  - Selling at ⚡ keeps the same average (+48.4 vs +48.9) and turns 16 % losing outcomes into almost none (win 99.7 %). The ⚡ position has already made its money; holding adds variance, not mean.
  - Halving the trail sits in between (+1 pp, win 92 %), MINE-significant, VERIFY not.
- **The placebo shows the mark is specific.** On 🌱 the same reactions cost −5.2 / −0.8 pp. On ⚡ they are neutral-to-positive.
- **Overall book effect is negligible** (0.8 % of trades): mean all trades +2.073 → +2.067 (sell) / +2.083 (tighten).

## Status
- Nothing built. Registry: `null_trim_on_fast_run` (research).
- If wanted later, a *risk* question (Sharpe / max drawdown of a portfolio that sells at ⚡) is the right next test. It is a different estimand from the mean.
