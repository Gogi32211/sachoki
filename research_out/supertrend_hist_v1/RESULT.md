# SUPERTREND_HIST_V1 — result (seal ba76f15ad4ae2aa7)

**0/1 — NULL. The first test stopped it.** H1 VERIFY M = −0.21 pp < +0.19. All three windows are negative.

| Buy flip, liquid-500, Book exit | MINE 2004-12 | **VERIFY 2013-21 (decides)** | HOLDOUT 2022-26 | ALL 2004-26 |
|---|---|---|---|---|
| fires / days / tickers | 15,015 / 1,922 / 1,272 | 15,865 / 2,050 / 1,230 | 8,640 / 1,062 / 913 | 40,499 / 5,144 / 2,081 |
| raw mean / median / up % | +0.65 / −0.03 / 49.9 | +1.80 / +1.44 / 54.4 | +0.86 / −1.42 / 46.9 | +1.18 / +0.43 / 51.2 |
| **M (vs same-day L500)** mean / median | −0.09 / −1.31 | **−0.21** / −0.74 | −0.08 / −2.98 | −0.12 / −1.34 |
| block / day bound | −0.32 / −0.32 | −0.53 / −0.46 | −0.60 / −0.50 | −0.30 / −0.28 |
| years with + sign | 5/9 | 5/9 (against in 2018-21) | 2/5 | 12/23 |
| A2 (band × ATR matched) | −0.20 | +0.05 | +0.48 | +0.05 |

Descriptive:
- **Momentum-matched** (same day × ATR quintile × ret10 quintile): the flip minus same-cell non-flip bars is MINE +0.04, VERIFY −0.21, HOLDOUT −0.31, ALL −0.13.
  - 81 % of flips sit in the top two ret10 quintiles, so the flip is a strength-chase.
  - It adds nothing beyond "it already rose", and is slightly worse than that.
- **Supertrend's own exit** (hold to the next Sell flip, median 29 bars), ALL:
  - raw +0.76, median −2.24, win 40 %;
  - SPY over the same dates +1.22 → **−0.46 vs SPY** (median −2.36);
  - the Book exit on the same fires: raw +1.18, win 51 %.
  - It is worse than SPY in every window: −0.17, −0.58, −0.75.
- **Full eligible universe M2:** MINE −0.05, VERIFY −0.41, HOLDOUT −0.14 (all NULL).
- **State lens** (any trend = 1 bar): ALL +0.01. Trend = −1: −0.01. The trend state carries no information.
- **Development lens:** bars 1, 2, 3 and 5 after the flip, ALL −0.07 / −0.06 / −0.07 / −0.08.
- **Sell flips (veto side):** ALL −0.08, HOLDOUT −0.39, VERIFY −0.01. All NULL, so it is no veto.
- **SPY regime:** SPY above its SMA200 +0.01, below −0.54 (ALL).
- **h20 fixed horizon:** ALL +0.01, median −0.01.
- **Price bands (ALL):** <$21 +0.84 (median −1.99, a tail), $21-89 −0.07, ≥$89 −0.58.

Notes:
- The raw rise is plain market drift: VERIFY raw +1.80 against the same-day L500 average of about +2.0.
- It matches the book's entry-timing law: pullbacks win and strength-chase loses.
- TradingView parity was not run (see SPEC). Algorithmic parity holds: 20/20 exact against the line-by-line Pine transliteration, with causality at 0/300.
