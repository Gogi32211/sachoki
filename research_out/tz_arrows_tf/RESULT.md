# TZ_ARROWS_TF — result (2026-12-02): arrows do NOT carry over to 1W / 1M

Plan and code: `PLAN.md`, committed before running (2e0c1bcc). Weekly contract vs the app's 1W codes: 99.6 %.

| | codes whose sign selection beat chance (auto) | ✅ passed | ⚠️ exploratory | ⚠️ weak |
|---|---|---|---|---|
| 1D (tz_arrows_v2) | 16 / 25 | 5 | 18 | 9 |
| 1W | 3 / 25 (Z1 7 vs 0, Z2G 5 vs 0, Z9 9 vs 0 — Z9 gives no arrow bars) | 0 | 4: Z1 ↑, Z2G ↓, T3 ↓, T5 ↓ | 5: Z10 ↑, Z1G ↑, Z4 ↑, T6 ↓, Z12 ↓ |
| 1M | 0 / 25 (all forced; real ≈ shuffled) | 0 | 0 | 1: Z10 ↑ |

**1W sides** (matched Δ vs the same code without an arrow; 2013-21 / 2022-26):

| Side | 2013-21 | 2022-26 | Note |
|---|---|---|---|
| Z1 ↑ | −0.07 (median +0.21) | +1.17 (median +0.21) | 9/14 years |
| Z2G ↓ | −0.24 | −0.55 (median −0.33) | n 222 / 131, 3/4 years; the only side that agrees with 1D, where Z2G ↓ is exploratory 13/14 |
| T3 ↓ | +0.02 (wrong side) | −1.49 | |
| T5 ↓ | +0.62 (wrong side) | −1.14 | flips between eras |
| Weak sides | — | — | one era only, n 138-282 |

**1M side:** Z10 ↑ −1.15 → +4.04 (n 206 / 80), which flips between eras, so it is noise.

**Move-phase atlas** (`1w/move_phase.json`, `1m/move_phase.json`, all bars 2004-26):
- On longer bars the codes sit at more extreme places, in the same direction as on 1D:
  - T2G / T2 sit at the top of the range (pos 86-88 after +6 % a week / +13-14 % a month);
  - Z2G / Z2 sit at the bottom (pos 13-16 after −7 % / −14-15 %);
  - T3 / T5 / T9 / Z1G / Z10 / Z6 sit in the lower third.
- The next move after the code ≈ the market:
  - 1W: median r20 between −0.0 and +0.27 vs the market's +0.13; the best year count is Z2G 16/24.
  - 1M: median r63 between −0.8 and +1.3 vs the market's +0.46; the best is Z4 16/23 (T10 +1.28 median but 12/23).
- Every code follows the market era by era (2022-26 negative almost everywhere, as the market was).
- 1M Z12 −0.83, 5/22 years: a rare month that gaps below the previous month's open (n 1,335). It may be gaps or data seams and is not trusted.

**Reading.**
- The 1D arrows rely on daily context marks (Wyckoff, RS, BUY, SHAPE …).
- On a weekly bar those marks describe only the last day or week, and they sort weekly codes no better than chance.
- On monthly bars nothing beats chance.
- The codes themselves are a "where are we" description (top after a rise, bottom after a fall), not a forecast, on every timeframe.

**Recommendation.** No forward seals and no 1W / 1M arrows by default. Showing the 9 1W sides as ⚠️ is possible only if the user wants it.
