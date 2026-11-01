# FOURIER_CYCLES_V1 — sealed spec (2026-11-01)

User's Pine **260522_Fourier Cycles** (TradingView, saved 2026-05-22), ported 1:1 to the daily frame.
Note: despite the name it is not a Fourier transform — each "cycle" is a band-pass `EMA(max(2,round(0.6p))) − EMA(round(1.5p))`
normalised by its own population stdev over p bars (phase −1 trough … +1 crest). All values known at close t; entry open t+1.

## Signal (defaults C1=200, C2=55, C3=18, phase thr 0.70, C1 strong 0.50)
- c2_tr = c2_ph < −thr & c2_ph > c2_ph[1] & c2_ph[1] ≤ c2_ph[2];  c3_tr = c3_ph < −thr & c3_ph > c3_ph[1]
- SYNC_UP = c2_tr & c3_tr;  STRONG_UP = SYNC_UP & c1_ph < −0.5;  STRONG_DOWN = c2_cr & c3_cr & c1_ph > 0.5 (mirror)
- warm-up: bar ≥ 300 within the ticker's series.

## Measuring unit
Protocol v2.1 Book21 (trail_v2, A2 = excess vs date × price band × ATR-quintile). Universe U = b.ok & finite A2 & finite RSI.
**Primary outcome = RSI-matched excess**: A2 − mean A2 of all U bars on the same day in the same RSI(14) bucket
(<30, 30-40, 40-50, 50-60, 60-70, ≥70). A cycle trough is usually oversold; this removes "it is just oversold".
Windows (purged, `in_window`): MINE 2004-01-02..2012-12-31, VERIFY 2013-01-02..2021-12-31, HOLDOUT 2022-01-03..2026-10-28 (non-independent, reported).

## T0 — deciding first test (MINE only)
For STRONG_UP and SYNC_UP (defaults): d = mean excess in MINE. Placebo: 200 per-ticker circular shifts of the event rows
(offset uniform in [60, L−60] per ticker, same signal count/clustering, lands on U rows only). **STOP if, for both signals,
d < +0.30 or d ≤ placebo p95.** On STOP the main tests are not judged (tables still written, marked non-confirmatory).

## Main tests (k = 4, α = 0.05/4, judged on MINE+VERIFY, verdict_v2 rules on the excess)
- H1 STRONG_UP buy (side +1) · H2 SYNC_UP buy (+1)
- H4 SYNC_UP inside RS+ (close/SPY > EWM200 of that ratio), excess vs same-day same-RSI-bucket **RS+** bars (+1)
- H5 STRONG_DOWN as avoid (side −1)
SUPPORTED = verdict_v2 SUPPORTED (|mean| ≥ 0.5, block bound on the claimed side, ≥ 12 years signed, share ≤ 0.25, ≥ 200 days, ≥ 100 tickers)
**and** MINE, VERIFY same sign **and** plateau: ≥ 7 of 9 grid cells (thr 0.5/0.7/0.9 × (C2,C3) = (40,13)/(55,18)/(70,23))
have the claimed sign in VERIFY (H1/H2/H4/H5 each on its own signal). WEAK = verdict_v2 WEAK. Else NULL.
Price bands ($5-21 / $21-89 / ≥$89) reported for every test.

## Descriptive (no verdict): the Slutsky check — "the cycles look good on the chart"
300 random tickers (seed 20261101, ≥ 1500 bars). For each, a synthetic price = same daily returns randomly permuted.
Run the identical filter on real vs synthetic: SYNC_UP / STRONG_UP per 1000 bars, median spacing between C2 troughs,
autocorrelation of c2_ph at lag 27 and 55. If synthetic ≈ real, the visible cycles are produced by the filter, not the market.
