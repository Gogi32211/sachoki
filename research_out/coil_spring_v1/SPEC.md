# COIL_SPRING_V1 — oscillator compression at the floor → shallow false breakdown → fast reclaim

Plan approved 2026-12-16 ("ki, daluqe da gaushvi"). Protocol v3, k = 2, α = 0.025 one-sided, seed 20261124.

## Data contract
- events.parquet: 10,294 rows · 1,463 chains · 2004-04-21 .. 2026-09-11 · 0 duplicate (tk, d) · PASS with warnings.
- WARN right-censoring (191 rows after 2026-04-23): excluded by `bk.in_window` + `bk.ok`.
- Intraday join on (raw sym, date): all four RSIs present on 81-98 % of frame rows per year (meta.json). A row without all four cannot start an episode.
- Knowability: 1H/4H RSI = the day's last bar (known at the close). Weekly RSI = the last COMPLETED week. Percentiles are expanding over the chain's own past, including today. The event is stamped on the reclaim bar r, and Book21 enters at r+1 open.
- Spot check: 4 random arm events re-derived from raw frame bars (box, break, reclaim) match.

## Question
After oscillator compression at a base floor:
- daily RSI 20-bar range ≤ 5th own-history percentile;
- RSI 1H/4H/1D/1W spread ≤ 30th own-history percentile;
- close in the lowest 20 % of the 60-day range.

Does a shallow false breakdown that reclaims fast beat the market (H1)? Shallow: a close below the 20-bar box low, with the lowest low ≤ 1 ATR under it. Fast: a close back inside the box within ≤ 2 bars.

Does it beat the same spring after a NOT-compressed floor (H2)?

## Arms (features.py)
| arm | definition |
|---|---|
| arm (COIL_SPRING) | compressed-floor start → first exit is down → reclaim ≤ 2 bars, depth ≤ 1 ATR |
| ctl (H2 control) | floor start with ampP ≥ 20 (not compressed) → same spring rule |
| late (descriptive) | compressed, reclaimed but > 2 bars or > 1 ATR |
| up (descriptive) | compressed, first exit up (stamped on the up-break bar) |

## Tests
- **First test (gates both):** MINE 2004-12 mean M(arm) < +0.25 → STOP.
- **H1:** M (Book21 market excess). Placebo: same-day random liquid-500 floor rows (pos60 < 0.2), 200 draws.
- **H2:** M(arm) − mean M(ctl) in the cell month × ATR half (≥ 2 ctl). Placebo: arm/ctl labels permuted within the cell, 200 draws.
- **SUPPORTED** needs all of:
  - VERIFY ≥ +0.19;
  - MINE > 0;
  - block bound > 0;
  - VERIFY > placebo p95;
  - ≥ 200 days and ≥ 100 tickers (MINE ∪ VERIFY).
- **WEAK:** VERIFY ≥ +0.10 and day bound > 0.
- **Else NULL.**
- **Windows:**
  - MINE 2004-01-02..2012-12-31
  - VERIFY 2013-01-02..2021-12-31
  - HOLDOUT 2022-01-03..2026-10-02 (descriptive; the rule was seen on 2022-26)

## Descriptive
- late / up / ctl groups.
- RSI new low below the box's RSI min vs holds.
- By year and by band.
- Plain % 5/10/20/40/60 from the next open.
- MFE40 / MAE40.
- 10-bar ±1 ATR.

## Known weakness
- **Origin is in-sample.** The rule was shaped on 16 hand-picked 2022-26 winners.
- **Onset definition changed before any 20-year outcome was seen.** The onset now requires compression AND floor on the same bar. Under this rule, AMD 2026-03 appears as an UP-first episode.
- **Percentile history differs from the exploration.** Percentiles here expand from 2004; the exploration used 2022+.
- **Corporate-action seams.** These can touch the intraday RSI around splits.
- **Small sample.** ~375 MINE arms means wide bounds.
- **H2 cell is month × ATR half,** because the events are too sparse for same-day cells.
- **≥ 2022 intraday RSI restarts on 2022-01-03** (HOLDOUT only). ctl starts do not require the intraday RSIs.

## Review
Independent review 2026-12-16: no blocker. Off-grid hist 1H/4H bars (start after the close) excluded via minute(date) = 30, features rebuilt.
