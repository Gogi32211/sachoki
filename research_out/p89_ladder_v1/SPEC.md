# P89_LADDER_V1 — the AMD P2 → P89 → P89 ladder and its co-signals (sealed, Protocol v3)

## Data contract (check_frame.py on data/p89_events.parquet, 2026-12-10)
- **Size:** 364,532 P89 bars (Book21.ok) on 8,653 keys, 2004-01-02 … 2026-09-30. Liquid-500 events: 71,339 (2.5-3.6 k a year).
- **Keys:** 0 duplicate (tk, d) rows.
- **Lake → Book21 join** on (sym, d): 1.0 of ok rows every year, 0 duplicate lake keys.
- **Atoms on the AMD case** (2026-03-27 … 04-06), read back from the lake: P2 03-31, P89 04-01 + 04-02, P50 04-01, P3 04-02, L34 / HILO / T9 / BEST 03-31, U3 / PU / VBO / G1L / T2G 04-01, G6 04-02.
  - FRI34 is the exception. The app shows it on 03-31, the lake's prod row does not. This affects only HOLDOUT, which is descriptive.
- **FAIL — "price steps > 35 % on close":** does not apply to an event table, whose consecutive rows are not consecutive bars.
  - test.py applies the same check to the 1D bars: an event with a one-day |log close step| > 0.35 on t−20 … t+21 is excluded.
- **WARN — atrp filled on a series' first bars:** these events have no EMA89 / 60-bar range, so d89 / pos60 = NaN. They are outside every cell and are dropped (467 / 242 liquid events).
- **WARN — ok / breadth_n constant:** by construction.
- **Knowability:**
  - All marks are read on bars ≤ t.
  - FLY = D-role bar on t + earlier roles (fly_engine).
  - ▽△ HL💪🏆 = bottom bar on t vs bottom bars t−30 … t−10 (anat_hl.py; HLRS_HIST_V1 contract).
  - Breadth uses only day-t closes of a causal liquid-500 (close ≥ 8, $vol ≥ 3 M).
  - Entry is the next open.
- **Era:** most marks were built on 2021-26. 2022-26 is descriptive only; MINE 2004-12 screens and VERIFY 2013-21 decides.

## Question
Do P89 bars that come after a P-ladder (P2 / P3 / P50 on t−3 … t−1), or with one of the AMD case's marks, or on a broad P89 day,
beat the other P89 bars of the same geometry cell over the next 20 sessions?

## Measure
- **M** = h20 (next open → close t+20) − the same-day mean h20 of liquid-500 eligible bars.
- **PC** = M − the mean M of base P89 events in the same cell and window. Cells with < 20 base events are dropped.
- **Cell** = band × ATR% tercile × pos60 tercile × d89 tercile × body tercile (243). The cuts come from MINE liquid P89 events (no outcome).

## Tests
- **H_L (pre-specified):** ladder P89 vs non-ladder P89.
  - First test: MINE mean PC < +0.19 → STOP.
- **Screen (MINE only, 17 items):** the 13 co-signals (w3 = t−2 … t), P3_SAME, BREADTH (≥ p90 of MINE days), COUNT (count3 ≥ 7 vs ≤ 3).
  - **PASS** = mean PC ≥ +0.5, ≥ 6 positive MINE years, plateau neighbour ≥ +0.25 (w5 / P3 on t−3 … t / breadth ≥ p80 / count5 ≥ 8 vs ≤ 4), n ≥ 100, ≥ 50 tickers, ≥ 50 days.
  - At most 3 survivors (by MINE mean).
- **Whole study STOP:** H_L stops AND nothing passes.
- **VERIFY 2013-21 decides each carried test, at α = 0.05 / k:**
  - **SUPPORTED** = mean PC ≥ +0.19, block bound > 0, ≥ 200 days, ≥ 100 tickers.
  - **WEAK** = ≥ +0.095 and day bound > 0.
  - Otherwise NULL.

## Descriptive
- Every arm in every window. Non-carried VERIFY numbers are not decisions.
- Arm and base vs the market.
- h5 / h10 / Book60. The ALL universe.
- P89 after a P89. The AMD-like composite (ladder ∧ count3 ≥ 7 ∧ breadth ≥ p90). Count tiers 0 … 9+.
- Each co-signal without a P89 vs with a P89 on the same bar: is it the signal's own edge?
- Price bands, medians, top-20 out, years, Fama-MacBeth.
