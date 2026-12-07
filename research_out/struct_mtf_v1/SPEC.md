# STRUCT_MTF_V1 — does an intraday 🧩 STRUCT confirmation make a 1D 🧩↑ mark better? (sealed, Protocol v3, k = 2)

**User decision (2026-12-07):** "da kidev ra mainteresebs es axali logika rac gavaketet 1H da 15min teimfreimebzec rom gavimeorot
sheizleba mtf kargi signali gamovides" → 5-line plan → "ki, gaasworo 100 da mere daiwye MTF".

## Question
A 1D 🧩↑ mark is a bar with an UP break of any kind: ▭ base exit, △ triangle break, or ╲ sloped pivot-line break (causal STRUCT v2,
`ai_journal/structure.py`). The study runs the SAME logic on 1H and 15m bars.

Does a 1D mark that the intraday STRUCT confirms beat the same 1D mark without that confirmation over Book60? Confirmation = an intraday
up break on the mark day or on the previous session. The claimed side is + (booster).

## Data contract
Checked with `data-contract-check` (check_frame.py --features --key ticker --date d) on data/events_1d.parquet, conf_1h.parquet,
conf_15m.parquet: **PASS** ×3.
- 92,118 rows each, 0 duplicate (ticker, d), 2,443 tickers, 2004-01-02..2026-09-25, 2.6-4.9 k rows and 626-692 tickers every year.
- No outcome column (features.py never reads A2 / R2 / returns). conf tables carry the event's row, ticker and d (join by row, 1:1).
- Universe is point-in-time (liquid-500 per day from the stitched Book21 frame, delisted names included), not a present-day list.
- Knowability: the 1D mark is stamped on bar t from bars ≤ t (causal detectors, cooldown counted forward); the intraday confirm uses
  bars of t and t−1 only; entry is t+1 open (Book21).
- Intraday basis: each intraday day is rescaled to the 1D close of that day (0.160 % of days differ > 2 %), so a store seam cannot
  produce a fake intraday break. 1H and 15m share the daily last close (verified on PFE and AAPL).
- Era: STRUCT v2 was designed on 2021-26 data → 2022-26 is descriptive only; 2004-21 is out of sample.

## Features (features.py — no outcome column is read)
- **1D event.** Up-break bars on liquid-500 days. liquid-500 = each day, the top 500 Book21-eligible names by close × avg_vol_20d.
  The detectors run on each chain's full 1D history, with atr_14 from the frame.
- **Intraday bars.**
  - Each day is rescaled to the 1D basis (× 1D close / last intraday close), so a corporate-action seam cannot create a fake break.
  - ATR is Wilder 14 on the intraday bars.
  - Detector parameters are identical in bars to 1D.
  - The detectors run on merged windows [t − WU sessions, t]: WU = 60 for 1H (420 bars), 20 for 15m (520 bars).
- **Validated.** The sliced windows were compared with a full-history run on random series (data/validate.json).
- **confirm_tf** = an intraday up break on any bar of day t or of the previous 1D session. It is known at t's close.
- **known_tf** = the intraday file has bars on t and on the previous session, and at least WU sessions before t.

## Measure, windows, tests
- **M** = Book60 raw (Book21: next open, 15 % stop, ATR×12 trail, 60 bars) minus the same-day mean of all eligible bars.
- **Δ(tf)** = mean M (known & confirmed) − mean M (known & not confirmed).
- **A2 Δ** (date × band × ATR matched) is reported, not deciding.
- **Windows** (purged by `in_window`): MINE 2004-01-02..2012-12-31 · VERIFY 2013-01-02..2021-12-31 · DESC 2022-01-03..2026-10-28.
  DESC is descriptive only, because STRUCT was designed on 2021-26.
- **First test, per hypothesis, on MINE:** STOP if Δ < +0.25, or if the confirmed share of known events is above 0.80 (no contrast).
- **Hypotheses:** H1 = 1H confirm · H2 = 15m confirm. k = 2, α = 0.025 one-sided.
- **Bound:** stationary block bootstrap (mean block 20 d, 5000 draws) over the union day calendar, both arms resampled jointly.
- **Verdict on VERIFY:**
  - SUPPORTED = Δ ≥ +0.19 AND block bound > 0 AND confirmed arm ≥ 200 days and ≥ 100 tickers.
  - WEAK = Δ ≥ +0.095 AND iid-day bound > 0.
  - Otherwise NULL.
  - Eras are reported, not required.

## Action
- Nothing changes in Superchart / Ultra / Brain / V4.
- SUPPORTED → propose a 1H/15m confirm tag on the 🧩 row, plus a forward seal.
- NULL → MTF STRUCT closed.

## Descriptive
- Arm stats per window.
- Δ by year and by era.
- Price bands.
- Δ inside ATR quintiles.
- 1D mark kind (▭/△ involved vs ╲ only).
- Structural-only intraday confirm (▭/△, not ╲).
- 1H and 15m both vs neither.
- The 1D mark itself vs the market.

## Priors (seen before the seal)
- STRUCT 1D: confluence is real (56 % vs 19 % chance), but returns ≈ market (project_auto_trendlines).
- SHELF_BREAK_V1 0/3 · TRIANGLE_V1 0/3 · trendline breaks NULL.
- July cross-TF echo law did not replicate at 20 y; 15m TZ arrows = yesterday's daily state; RSI_COIL_MTF 15m adds ≈ 0.
- Features (no outcome): confirmed share 1H 0.767 / 0.757 / 0.752, 15m 0.983 / 0.981 / 0.978 (2004-12 / 2013-21 / 2022-26).
  **H2 will STOP** on the > 0.80 rule — known from the features before the seal; k stays 2 as approved.
- Expectation: NULL for H1 as well.
