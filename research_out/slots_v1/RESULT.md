# SLOTS_V1 — RESULT (run 2026-11-01, spec 0e25170)

**STOP at T0:** Sharpe(40) − Sharpe(10) in MINE = −0.42 (bar +0.15). More slots make the book WORSE, in both windows.

| N | MINE CAGR / Sharpe / maxDD | random-order Sharpe (median, p05..p95) | VERIFY CAGR / Sharpe / maxDD | random-order Sharpe |
|---|---|---|---|---|
| 5 | +5.9 % / 0.36 / −55 % | 0.00 (−0.38..0.22) | +6.1 % / 0.37 / −41 % | 0.28 (0.05..0.49) |
| 10 | +1.6 % / 0.18 / −59 % | −0.02 (−0.25..0.16) | +6.6 % / 0.43 / −47 % | 0.31 (0.23..0.60) |
| 20 | −4.1 % / −0.09 / −68 % | −0.06 | +5.4 % / 0.38 / −42 % | 0.30 |
| 40 | −6.8 % / −0.24 / −67 % | −0.22 | +2.2 % / 0.21 / −49 % | 0.19 |
| 80 | −18.6 % / −0.91 / −85 % | −0.84 | −3.7 % / −0.13 / −57 % | −0.15 |
| SPY | +2.8 % / 0.24 / −57 % | | +13.1 % / 0.83 / −34 % | |
| IWM | +4.7 % / 0.30 / −60 % | | +11.2 % / 0.61 / −42 % | |

Reading:
- The live order ≈ random order (RANK_POOL_V1 again): the spread between seeds is as large as between N.
- The decline with N is mostly the **$1-per-side fee on a $10k book** (80 slots = $125 positions → ~1.6 % per round trip)
  plus every extra slot buying more of the same thin pool; the pool itself is ≈ 0 in MINE and well below SPY/IWM in VERIFY.
- No N beats buy-and-hold IWM/SPY in VERIFY. The account line stays closed (📜 20-y retest); more slots are not the lever.
