# T9_ZONE_DESC — T9 inside an accumulation zone, 20 years (descriptive, not sealed)

User 2026-11-28, from AMD 1D 2026-03-16 / 03-31: T9 in the Feb–Mar zone started the rise. The AMD case table (17 T9 bars) suggested that winners had a tight range after Z-absorption, L34 on the bar, RSI 40-55 and △1H, and that losers had 4H ▲ with a strong BUY.

**Universe:** liquid-500, point in time.

**Measure:** M20 = h20 minus the same-day L500 mean, averaged per day. Brackets are the 95 % day-bootstrap interval. A2 = ATR-matched excess (base A2 +0.18 / +0.57).

## Result: T9 adds nothing to the zone; the AMD picture does not generalise

| arm | 2004-21 day-mean | yrs + | 2022-26 | note |
|---|---|---|---|---|
| T9 (all) | −0.15 [−0.28, −0.02] | 10/18 | +0.02 | T9 alone ≈ 0 / slightly negative |
| ACC zone without T9 | +0.04 | 11/18 | −0.06 | |
| T9 ∧ ACC | −0.04 | 8/18 | −0.25 | **T9 adds nothing to the zone** |
| T9 ∧ ACC2 vs ACC2 ∧ ¬T9 | +0.06 vs −0.01 | 10/18 | −0.23 vs −0.19 | noise |
| T9 outside the zone | −0.41 [−0.70, −0.10] | 9/18 | +0.28 | the zone shields T9, not the other way round |
| T9 ∧ Z-run (≥ 2 Z in 4 bars before) | −0.17 | 11/18 | −0.15 | 0 |
| T9 ∧ L34 vs T9 ∧ ¬L34 | −0.10 vs −0.20 | 11/18 | −0.18 vs +0.12 | reverses in 2022-26 |
| T9 ∧ 4H▲ vs T9 ∧ ¬4H▲ | −0.19 vs −0.14 | 9/18 | −0.32 vs −0.01 | no warning |
| T9 ∧ △1H vs T9 ∧ ¬△1H | +0.03 vs −0.18 | 11/18 | +0.06 vs −0.04 | small; △1H alone +0.02 |
| T9 ∧ BUY🟢 | **−1.08 [−1.85, −0.45]** | 3/18 | −0.22 | A2 +0.10, so ATR-cell driven |
| BUY🟢 ∧ ¬T9 (control, post-hoc) | −0.41 [−0.63, −0.19] | 7/18 | +0.20 | BUY🟢 itself lags in 2004-21 |
| AMD-like: T9 ∧ ACC2 ∧ Zrun ∧ L34 ∧ RSI 40-55 ∧ ¬4H▲ | +0.21 [−0.04, +0.45] | 11/18 | −0.21 | median +0.12, top-10 tickers removed +0.04 |
| zone-only twin of AMD-like (no T9) | +0.03 | 12/18 | −0.03 | |

## Notes

- **AMD-like combination.** n = 3599 events, 1776 days, 869 tickers. It is post-hoc: picked from one ticker's 17 bars. It is not significant and turns negative in 2022-26. Removing the top-10 tickers leaves +0.04.
- **T9 ∧ BUY🟢.** The raw −1.08 almost vanishes when ATR-matched (A2 +0.10). BUY🟢 fires on high-volatility oversold names whose cell lags anyway. This is not a T9-specific veto. The BUY🟢 lag in 2004-21 is a separate observation; it was positive in 2022-26.
- **Price bands.** T9 is positive only below $21 (+0.6, the same as the base). It is ≤ 0 at $21-89 and at ≥ $89.

## T9_SEQ3_DESC — 3-bar X → Z → T9 sequences from AMD (descriptive)

**Scope.** 127,975 L500 T9 events that have two bars before them. They form 162 code sequences, or 2,500 sequences when the L code is included.

**Base.** All T9: −0.28 (2004-12) / −0.02 (2013-21) / +0.03 (2022-26).

**AMD's sequences flip sign between windows.**

| AMD date | sequence | 2004-12 | 2013-21 | 2022-26 | positive years | note |
|---|---|---|---|---|---|---|
| 03-16 | Z2G·L46 → Z2·L5 → T9·L34 | +0.54 | −0.29 | +0.99 | 10/18 | |
| 03-31 | T5·L5 → Z4·L46 → T9·L34 | — | — | — | — | only 63 cases in 20 years |
| 03-31 | T5 → Z4 → T9 (codes only) | −0.50 | −0.46 | +1.02 | — | |
| 08-31 | Z3·L46 → Z2G·L5 → T9·L12 | −0.73 | +0.09 | +7.22 | — | n = 35 in 2022-26 |

**Persistence from 2004-12 to 2013-21.**

| sequences compared | Spearman ρ | top-20 % in 2004-12 | same sequences in 2013-21 |
|---|---|---|---|
| codes only (65 sequences, n ≥ 200 in each window) | +0.13 | +0.65 | +0.07 |
| codes + L (101 sequences, n ≥ 100 in each window) | +0.15 | +1.04 | +0.24 |

Picking a 3-bar sequence on one decade keeps about 10-25 % of its effect in the next. This matches the earlier closed-null record for 3-bar sequences (RARE_SEQ_V1, SEQ_DSR14).

## Rare T9 sequences (descriptive, user: "small repeat counts may still be good — collect many of them")

### T5·L5 → Z4·L46 → T9·L34 (AMD 2026-03-31)

63 events, 61 tickers, 53 days.

| window | events | mean M20 | median | win | day-mean |
|---|---|---|---|---|---|
| 2004-12 | 28 | −1.73 | — | 32 % | — |
| 2013-21 | 17 | +0.68 | — | 53 % | — |
| 2022-26 | 18 | +4.23 | −0.66 | — | +1.17 |
| all | 63 | — | −1.03 | 41 % | −0.15 |

- In 2022-26, 4 of the 18 events are on one day, 2026-03-31 (AMD +57).
- Positive years: 7/22.
- Removing the top-3 events gives a mean of −1.28.

### Rare-sequence basket

Method: take the best 20 % of rare sequences in 2004-12 and track them in later windows.

| rare sequences | 2004-12 mean | 2013-21 top basket | 2013-21 bottom basket | 2013-21 all T9 | 2022-26 top / bottom |
|---|---|---|---|---|---|
| with L, n 20-100 (500 sequences) | +2.27 | −0.38 | −0.05 | −0.02 | +0.14 / −0.25 |
| with L, n 10-40 | +3.12 | −0.36 | — | — | −0.49 |
| codes only, n 20-100 (8 sequences in the top 20 %) | — | +0.27 | −0.46 | — | +0.55 / +1.04 |

The basket of past winners is worse than the bottom basket in the next decade. Same answer as the sealed RARE_SEQ_V1 (0/3).

## T3 → Z4 → T9 (user 2026-11-29, SNDK 2026-03/04 screenshot) — lookup on t9_seq3_events.parquet, descriptive

| sequence | 2004-12 | 2013-21 | 2022-26 |
|---|---|---|---|
| T3 → Z4 → T9 | −0.06 (n 753, median −0.46, 4/9 yrs) | −0.36 (n 684, median −0.69, 2/9) | +1.30 (n 263, CI −0.67..+3.81) |
| T3·L12 → Z4·L46 → T9·L34 (exact screenshot) | −0.59 (n 108) | −1.07 (n 78) | +0.71 (n 35) |
| any → Z4 → T9 | +0.31 | −0.14 | −0.12 |
| all T9 | −0.28 | −0.02 | +0.03 |

**Read.** Over 2004-21 the sequence is ≈ 0 to negative. It is positive only in 2022-26, the same recent-era pattern seen before. The SNDK rally is one case.
