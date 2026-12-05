# Z_GREEN_A_V1 — does a green A > 10 candle after a high-A Z bar start a reversal? (sealed 2026-12-05)

**User:** "xSirad magali qula Z bars aqvs ... magalquliani z baris Semdeg dadebiti santeli romlis A scorec > 10 ze — es xdeba tu ara shemobruneba" → frequency count + 5-line plan → "ki, daiwye".

## Data contract (CONTRACT.json)
- feat.parquet (sha16 085c07448cde7c97): 13,340,950 (sym, d) rows 2017-12-01..2026-10-28, 0 duplicates; A from 2018-01-02.
- Join to Book21 by raw symbol + date: 100 % every year (all rows and A rows).
- Liquid-500 coverage 2018-26: A 100 %; TZ code 85-97 % (rises over time). Rows without a code are excluded from the arm and both controls alike.
- Candles: T = green 100 %; Z without Z7 = red; **Z7 is the doji code (close = open)**, the first contract run failed on a wrong "every Z is red" rule, fixed before sealing.
- Previous bar = previous frame row of the same chain: every arm event is 1 session after its Z bar.
- WARN "A = 0 on 45 % of a symbol's first scored bars (12 % later)" → warm-up guard: chain age ≥ 120 bars and ≥ 20 scored rows of the symbol before t (drops 659 arm events 2018-26).
- WARN "keys start late / end early" → A exists only on liquid-mask bars (close ≥ 8, $vol ≥ 3 M); the universe is point-in-time liquid-500, not a present-day list.
- Knowability: A and the TZ code are known at the close of bar t; entry is the next open (Book21). row_score / TZ stores are rebuilt nightly → frozen in feat.parquet.
- Era: A's frozen points were fitted on 2004-21 RAW outcomes → 2018-21 is in-sample (descriptive), 2022-26 decides.

Counts (no outcome read; purged windows):

| | DESC 2018-21 | DECIDE 2022-26 |
|---|---|---|
| arm (high-A Z → green A > 10) | 25,482 / 908 days / 852 tickers | **37,002 / 1,137 days / 887 tickers** |
| c1 (high-A Z → not green) | 25,289 / 909 / 819 | 37,788 / 1,142 / 851 |
| c2 (green A > 10, previous bar not high-A Z) | 49,677 / 922 / 979 | 73,486 / 1,173 / 965 |
| green A ≤ 10 after high-A Z | 1,634 | 2,132 |

Arm's previous Z code 2022-26: Z2G 14,656 · Z2 7,331 · Z1G 3,787 · Z4 2,452 · Z1 2,184 · Z6 1,628 · Z10 1,479 · others < 1,000.

## Question and tests
Liquid-500 at bar t; Book exit from the next open (+15 bp). k = 2, α = 0.025 one-sided, **DECIDE 2022-26 decides**.

- **H1 — does the green bar add? (first test)** Each arm event's R2 minus the mean R2 of c1 events on the same day. Mean < +0.19 → **STOP**: H1 NULL, H2 not tested.
- **H2 — does the high-A Z before it add?** Each arm event's R2 minus the mean R2 of c2 events in the same day × same-day A-decile-of-bar-t cell.
- SUPPORTED = mean ≥ +0.19, block bound > 0, ≥ 200 days, ≥ 100 tickers; WEAK = ≥ +0.095 and day bound > 0.

Descriptive: H1 matched on the same previous Z code; absolute return vs the same-day liquid-500 (arm, c1, c2, green A ≤ 10, any day after high-A Z); turn = the two-bar low not broken in the next 10 / 20 bars; h5 / h10 / h20; price bands; years; Z and T codes; A dose; SPY regime.

## Honesty
- Prior expectation NULL: A doesn't catch bottoms; A doesn't separate inside Z2G·L46; waiting one bar after high A costs −0.28; daily states show a 1-day reversal.
- The green day follows a high-A Z about half the time and 94 % of those already have A > 10 — the A condition hardly filters.
- A's level effect in 2022-26 is already known (+0.50 top decile), so the absolute return is descriptive only; the decision is on matched differences.
- Even SUPPORTED would be a seen-period result for A → only a forward seal could lead to a build. Nothing in the Brain / V4 changes without the user's ✅.
