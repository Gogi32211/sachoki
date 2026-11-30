# A_SCORE_SUCCESS_V1 — how successful is a high 🎚 A? (descriptive, 2026-11-30)

**Status.** Descriptive only, NOT a verdict. 2022-26 was seen and 2004-21 is in-sample. ROW_SCORE_FWD_V1 decides.

**Pre-registered "works" check** (2022-26, same-day top decile, h20 market-excess M): **all criteria met.**

| Criterion | Result | Met? |
|---|---|---|
| M ≥ +0.19 | +0.50 | ✓ |
| Block bound > 0 | +0.32 | ✓ |
| Positive years | 5/5 | ✓ |
| Median M > 0 | +0.17 | ✓ |
| ATR-matched (A2) keeps ≥ half | +0.40, 79 % | ✓ |
| Oversold-matched (day × RSI-q × dd60-q) keeps ≥ half | +0.51, 91 % of the unmatched +0.56 | ✓ |

**Ladder, h20 M (2022-26).** Monotone dose-response:

| A bucket | M |
|---|---|
| dec1 | −0.93 |
| dec2 | −0.70 |
| dec3 | −0.20 |
| dec5 | +0.18 |
| dec8 | +0.29 |
| dec10 | +0.50 |
| top 1 % | +0.78 |
| A ≥ 30 | +0.78 |

- Win % runs from 46.2 (dec1) to 53.0 (A ≥ 30).
- **The low end is the stronger signal (avoid), not the high end.**

**Book60 M (2022-26):**
- dec10 +0.37;
- top 1 % +0.63;
- A ≥ 30 +0.83;
- dec1 −0.91.

**2004-21 (in-sample) is weaker:**
- dec10 h20 M +0.19, block bound +0.09.
- 13/18 years positive.
- ≥ $89 band −0.56, while the 2022-26 ≥ $89 band is +0.22. The effect varies by era and price.

**Bottom-catch is NOT supported.** This is the share of fires whose low was the lowest low of the next 20 bars:

| Period | dec10 | A ≥ 30 | dec1 | all |
|---|---|---|---|---|
| 2022-26 | 13.8 % | 16.0 % | 13.9 % | 13.6 % |
| 2004-21 | 15.6 % | 17.1 % | 15.0 % | 15.1 % |

- Median MAE is the same as for all bars: −11.4 vs −11.7.
- A ranks forward drift. It does not time the low.
