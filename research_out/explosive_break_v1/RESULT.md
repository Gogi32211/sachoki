# EXPLOSIVE_BREAK_V1 — 0/1 NULL (seal 03cf468634da2da1). The first test passed; VERIFY missed the bar; 2022-26 reversed

**An "explosive" ▭ up exit (close ≥ 1.4 ATR above the ceiling and volume ≥ 1.5×) beat the other exits on the unseen universe
(ranks 501-2000) in 2004-21. The edge is a fatter right tail, it shrank era by era, it missed the VERIFY bar, and it reversed
in 2022-26.**

## Data
- 66,371 drawn ▭ up-exits on rank 501-2000 days, 2004-26, 6,307 tickers.
- Explosive exits: 13,345 (20 %).
- Outcome: Book exit, market excess (M2) decides.

## H1 — explosive vs the other up exits
| window | D vs market | raw D | block bound | day bound | explosive raw (median) | others raw (median) |
|---|---|---|---|---|---|---|
| MINE 2004-12 | **+0.75** (first test pass) | +0.75 | **+0.37** | +0.30 | +1.34 (+0.02) | +0.59 (−0.45) |
| VERIFY 2013-21 | **+0.44** | +0.65 | −0.21 | −0.06 | +2.14 (+0.10) | +1.50 (+0.58) |
| HOLDOUT 2022-26 | **−0.56** | −0.41 | −1.28 | −1.23 | −0.40 (−3.66) | +0.01 (−3.45) |
| pooled 2004-21 | +0.59 | +0.67 | +0.23 | +0.24 | +1.81 (+0.17) | +1.14 (+0.20) |

**Verdict: NULL.**
- SUPPORTED needed VERIFY ≥ +0.5 with a block bound above 0. VERIFY reached +0.44 with a bound of −0.21.
- WEAK needed a VERIFY day bound above 0. It was −0.06.

## Descriptive
- **Years:** 14/18 positive (2004-21). The negative years are 2008, 2009, 2014 (−2.0) and 2021 (−3.1).
- **Eras:** 2004-07 +0.88 · 2008-12 +0.56 · 2013-17 +0.54 · 2018-21 +0.31 · 2022-26 −0.56. The edge decays steadily.
- **Tail-driven:** win rates are equal (50.5 % vs 50.6 %), and so are the medians (+0.17 vs +0.20). The difference sits in the mean,
  so it comes from a few large winners.
- **Components (2004-21, vs market):**

  | component | vs market |
  |---|---|
  | explosive (distance + volume) | +0.57 |
  | distance only | +0.30 |
  | **volume only** | **−0.54** |
  | neither | +0.15 |

  A heavy-volume exit that closes close to the ceiling is the worst kind. This is post-hoc, and in 2022-26 that cell is ≈ 0.
- **Price bands (2004-21):**

  | band | vs market |
  |---|---|
  | < $21 | +1.16 |
  | $21-89 | +0.27 |
  | ≥ $89 | +0.78 |

## What follows
- The rule is not a signal.
- The liquid-500 forward read EXPLOSIVE_BREAK_FWD_V1 (seal 4e124c7465ff5bfc, read ≥ 2028-04-03) stays sealed as planned.
- "Volume-only exits are bad" is post-hoc. It could only become a new sealed or forward test.
