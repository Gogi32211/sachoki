# SOS_VETO_V1 — 0/2 STOP (seal 210766abfe8b5290)

The first test is decisive: on MINE 2004-12, both SOS marks are on the wrong side of the veto.

| | n | days | tickers | MINE | VERIFY | pooled | block bound | years < 0 | median | verdict |
|---|---|---|---|---|---|---|---|---|---|---|
| H1 phys SOS★ | 4,225 | 1,583 | 2,517 | **+0.37** | −0.04 | +0.14 | +0.81 | 10/18 | −1.84 | STOP |
| H2 wyc SOS | 5,742 | 1,747 | 2,914 | **+0.35** | −0.06 | +0.12 | +0.80 | 10/18 | −1.61 | STOP |

x = A2 − the mean A2 of the same date's non-arm bars. Universe: ATR ≤ 10 %, ≥ 200 bars warm-up.

**Descriptive**

- **Two-sided hit, 2004-21:**
  - SOS★: UP −1.9 / DOWN −0.6 / FLAT +2.5 pp;
  - wyc SOS: UP −1.1 / DOWN −0.4 / FLAT +1.4 pp.
  - Fewer +15 % moves, but no more −15 % moves. That is a little calmer, not a worse trade.
- **Mean vs median:** the mean is ≈ 0 while the median is about −1.8. The trade is typically a small loss with a right tail, the same shape as the market's dip bars.
- **By price band:** $89+ is −0.63 (n 398), $5-89 is +0.15..+0.26. Ended series are 0.6 %.
- **Rule parts, pooled (MINE / VERIFY):**

  | part | pooled | MINE | VERIFY |
  |---|---|---|---|
  | C1: bounce in a downtrend without the spike | −0.23 | +0.28 | −0.67 |
  | C2: spike without the bounce | −0.16 | | |
  | EMA50 < EMA200 alone | −0.51 | +0.18 | −1.11 |

  SOS does not add anything to the downtrend state. In 2013-21, being in a downtrend was the negative ingredient (the era law).
- **Edge fire-days:** with SOS vs without on the same date, −0.18 / −0.13, day bound > 0 (not significant).
- **HOLDOUT 2022-26 (the window the idea came from):**

  | | 2022-26 mean | median | UP |
  |---|---|---|---|
  | SOS★ | −1.96 | −5.0 | −5.5 |
  | wyc SOS | −1.81 | −4.7 | −5.0 |

  The effect is negative in every year from 2022 to 2026. It is real in the current era, but not over 20 years: 2004-12 was positive. It is the same dip → momentum era flip already recorded for the downtrend state and the oversold signals.

**Conclusion:** no SOS veto. The 2021-26 ↓ in MOVE_PROFILE_V1 is the current era's downtrend penalty, not a property of SOS.
