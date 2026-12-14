# REVERSAL_ANATOMY_V1 — spec (sealed 2026-12-14; plan approved by the user "ki")

**Question (the user's).** Reversals from the bottom up. T9·L34 and T5·L43 look "more or less good" at turns; we have many descriptor
lines; 5-7 bars before a turn the chart should already show signs of a trend change. Are our signals enough to recognise a
reversal — and if not, what is missing?

**What is already on record** (so this study does not repeat it): WHY_ZERO_V1 (15 marks: recall at bottoms 98.6 % vs 98.3 % at a
random bar; T9 ×1.24 / M +0.01, L34 ×0.89 / M +0.03; Coil-Floor ×3.3 / M +0.25), BOTTOM_EVIDENCE_V1 (count of layers 6 % → 25 %,
no money; LightGBM over ~330 signals +0.017 AUC, 2021-26), SEQ3_TURN_V1 0/424, ACC_STATE_V1 0/32, TURN_V1 0/3, FLOOR_REPEAT_RS_V1
(repetition of L34 / T9 at a floor in RS names +0.21, fragile). **Not done before:** the 7 bars before the turn as ONE count of
independent axes on 20 years; the bottom split by type; the share of a reversal that is the market's own next 20 days.

## Data contract
- Book21 stitched frame 2004-01-02 … 2026-10-28. EVAL rows = ok rows in the day's top 500 by close × avg_vol_20d, ≥ 60 bars of
  series history, no close-to-close step > 35 % into any of the bars t−19 … t: **2,788,545**. Frame-to-lake match 100.0 % (also at t−7).
- `check_frame.py --features` (2026-12-14): `data/placebo.parquet` **PASS**; `data/anchors.parquet` **PASS with 3 warnings**, answered:
  - `g_tr_atr`, `g_atrp`, `g_rsi` "filled on each series' first 5 bars" — the table holds only rows with ≥ 60 bars of history, so a
    symbol's first rows in the table are not the first bars of its series; ATR14 / RSI14 come from the frame's own columns.
  - (first run FAILED on a column named `a2`, read as the outcome column A2 → the axis columns were renamed ax1 … ax6 in the producer
    and the tables rebuilt.)
  - "keys ending > 30 d before the data end 99.7 %" is expected: an anchor is an event, a symbol's last anchor is usually months old.
- Knowability: every feature at t uses bars ≤ t (rolling windows end at t; lags are read inside the series, which has ≥ 60 bars
  before t). The six axes use bars t−7 … t−1 (ax3 also the reference low of t−10 … t−8). `features.py` reads no return and no bar
  after t. The label is computed only in `test.py`, strictly forward of t. Entry for the money test is the next open (Book21).
- The cells treat the run length as 0-1 / 2-3 / 4+ new closing lows in t−9 … t; a doji counts as not green.
- Era: the axes are new and built from OHLCV + three lake marks; the lake marks in H3 were designed on 2021-26, so 2022-26 is
  in-sample for them — HOLDOUT is descriptive.
- Exposure: ax2 (L34 / L43 / T9 in the last bars) was already read on returns today in FLOOR_REPEAT_RS_V1, on all windows. The
  ladder is therefore also reported without it (N5).

## Definitions
| item | rule |
|---|---|
| ANCHOR (bottom zone) | the lowest close of t−19 … t was set on t, t−1 or t−2 (j = 0 / 1 / 2). 556,825 rows · 2,433 tickers · 5,692 days (2004-12 224,502 · 2013-21 211,337 · 2022-26 120,986) = 20.0 % of EVAL rows |
| LABEL | in bars t+1 … t+20 a close ≥ close[t] + 3 × ATR14[t] comes before any close < zl (the zone's lowest close); unknown (row left out) when the series ends inside the 20 bars with no barrier touched |
| ax1 supply fades | supply bar = red, volume > previous, low < previous low; count in t−3 … t−1 < count in t−7 … t−4 — true on 33.7 % of anchors |
| ax2 demand appears | ≥ 1 bar in t−7 … t−1 with L34, L43 or T9 — 66.2 % |
| ax3 thrust shortens | m0, m1, m2 = min low of t−10…t−8, t−7…t−4, t−3…t−1; (m0 − m1) ≥ 0.5 ATR and (m1 − m2) ≤ 0.5 × (m0 − m1) — 27.1 % |
| ax4 range narrows | mean true range t−3…t−1 ≤ 0.8 × mean true range t−7…t−4 — 20.5 % |
| ax5 closes lift | mean CLV t−3…t−1 ≥ mean CLV t−7…t−4 + 0.10 — 24.6 % |
| ax6 RSI divergence | lowest close of t−3…t−1 below the lowest close of t−7…t−4, RSI14 on that bar higher — 11.6 % |
| N | count of true axes: 0 13.8 % · 1 34.3 % · 2 23.1 % · 3 16.3 % · 4 8.9 % · 5 3.3 % · 6 0.4 % |
| rungs | **top N ≥ 4 (12.6 %, 70,094 rows)**, **bottom N ≤ 1 (48.1 %, 267,709 rows)** — fixed before any outcome; without ax2: N5 ≥ 3 (16.3 %) vs N5 = 0 (39.3 %) |

## Tests (k = 3, α = 0.0167 one-sided)
- **Adjustment.** Label and M are residualised on day effects + cell effects (year × ATR quintile × price band × candle colour ×
  (j, dist bucket) × run length). So the two rungs are compared on the same days, at the same location, with the same candle.
- **First test.** MINE (2004-12) lift < 1.10 → STOP: H1 and H2 are NULL, numbers shown as description.
- **H1 — the ladder identifies.** lift = (p + r_top) / (p + r_bottom). SUPPORTED = pooled ≥ 1.25, block bound > 1, MINE > 1,
  VERIFY > 1, ≥ 200 days, ≥ 100 tickers. WEAK = ≥ 1.125 and day bound > 1.
- **H2 — the ladder pays.** diff of residualised M, top − bottom. SUPPORTED = pooled ≥ +0.19, block bound > 0, MINE > 0, VERIFY > 0,
  and the top rung's own M vs the market > 0. WEAK = ≥ +0.095 and day bound > 0.
- **H3 — all signals in one model.** LightGBM, fixed parameters, trained on MINE anchors, read once on VERIFY:
  AUC(geometry + context + axes + 3,045 signal columns) − AUC(geometry only). SUPPORTED = ≥ +0.02 and block bound > 0, confirmed
  only after a causality read of the 15 highest-gain signal features. WEAK = ≥ +0.01 and bound > 0.

## Pre-seal checklist (2026-12-11 rules)
1. Arms counted with code: `data/meta.json` (rungs above).
2. Entry clock = benchmark clock: M = Book21 return (entry next open, Book exit) minus the same-day mean of all ok rows with the same
   entry and exit. The label is close-to-close from t — no benchmark involved.
3. Placebo on ordinary stock-days with the same bins: built in (`placebo.parquet`, 2,231,720 rows), reported next to the verdict.
4. Overlap: j = 0 / 1 / 2 rows of one zone overlap — they are ONE event set, tested once; MINE and VERIFY are purged time windows.
5. Fresh read of `features.py` + `test.py` by an independent agent before sealing — done, **one blocking defect found and fixed**:
   - ax4 summed true ranges through a frame-long float cumulative sum; the stitched frame holds series with split-adjusted prices
     up to 1e17, after which ordinary ranges rounded to 0 → ax4 was falsely true on 51.8 % of anchors (≈ 100 % for the tickers late
     in the frame). Now direct sums of the seven bars: 20.5 %, flat along the frame. Tables rebuilt, rungs re-read (still no outcome).
   - smaller fixes: unknown label for a truncated horizon; day / ticker minimum counted on the top rung; top-40 signal features and
     family gain shares stored for the H3 causality read; two-way fit iterated to convergence and logged; the seal pins the
     producer and data hashes (`inputs_sha256`); step guard widened from t−10 … t to the zone window t−19 … t.
   - clean on read + synthetic checks: no lookahead in the features, no cross-series reads, label / purge / cells / bootstrap /
     verdict rules match the spec, train rows = MINE only.
6. One study, one heavy job.

## Descriptive (no verdict)
every rung; ladder without ax2; each axis alone; by year; bottom types V / BASE / GRIND; the turn bar's eight descriptor classes and
the marks L34, L43, T9, T5, T5·L43, T9·L34; event-time atlas k = −7 … +3 (k > 0 is hindsight); model score deciles with money;
the oracle "market's next 20 bars" (not knowable — only to size what no bar signal can supply); which real bottoms the model
misses; HOLDOUT 2022-26.
