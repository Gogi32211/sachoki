# RSI_COIL_MTF_V1 — 1/1 SUPPORTED (fragile): F6 = 1H RSI washed out (< 25) during the 1D retest
seal da67d106b91cc04f · MINE 2004-12 picks one of 6 filters, VERIFY 2013-21 confirms · Book60 market excess M

| filter (MINE pick → VERIFY) | MINE Δ | VERIFY Δ | VERIFY bounds | arm M (VERIFY) | verdict |
|---|---|---|---|---|---|
| **F6 min 1H RSI over the 1D retest days < 25** | **+0.35** | **+0.30** | block +0.017 · iid +0.10 · 4/9 years | +0.36 vs rest +0.07 (n 46.8k, 2,169 days) | **SUPPORTED** |

**The other filters (descriptive).**

| filter | MINE Δ | VERIFY Δ |
|---|---|---|
| F1 1H close ≥ 60 | +0.11 | +0.13 |
| F2 1H close < 50 | −0.19 | −0.12 |
| F3 15m close ≥ 60 | −0.11 | +0.11 |
| F4 15m close < 50 | +0.08 | −0.16 |
| F5 1H min ≥ 35 | −0.25 | −0.06 |

**Audit (post-hoc, descriptive).**
- **F6 arm alone 2004-21:** M +0.36 (median −1.18), block bound +0.19, 13/18 years, works in all four eras. Top-20 tickers removed: +0.36.
- **Ladder of the 1H retest minimum:** 0-15 +0.02 · **15-20 +0.34 · 20-25 +0.38** · 25-30 +0.06 · 30-35 +0.06 · ≥ 35 +0.02. A deep but not extreme intraday washout; the extreme one (< 15) does not pay.
- **Fragility.**
  - VERIFY Δ is positive in only 4/9 years and is carried by 2020 (+1.46) and 2021 (+1.25). MINE is 6/9 years.
  - By ATR quintile the Δ is +0.14 / +0.20 / +0.28 / −0.10 / **+1.46** (top quintile).
  - Fama-MacBeth with 9 factors: MINE −0.01 (t −0.05), VERIFY +0.37 (t 1.3). It is largely the high-volatility / dip factor mix.
- **Bands:** Δ positive in all three (< $21 +0.37, $21-89 +0.23, ≥ $89 +0.65), arm M < $21 +0.91 / ≥ $89 −0.37.
- **Direction is opposite to "intraday confirms":** the better 1D coil signals are those whose 1D retest had an intraday 1H washout, i.e. absorbed weakness again. F5 (intraday held above 35) is the worse side.

**Next.** 2022-26 is unseen for this split, because the hist intraday store ends in 2021. A HOLDOUT read on 1H built from the Massive 1m B store (2022-26) can be sealed before it is computed.
