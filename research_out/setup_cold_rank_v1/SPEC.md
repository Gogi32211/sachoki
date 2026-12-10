# SETUP_COLD_RANK_V1 — same-day COLD vs WARM setup fires (sealed, Protocol v3)

## Data contract (features.out, 2026-12-10)
- **hist pairs:** 76 setups, 4,189,825 (setup, Book21 row) pairs, 2,553,374 ticker-days. From contra_setup_v1 fires_book21: match 1.0, 0 duplicates.
- **prod pairs:** data/brain_edge_fires.parquet. 54 codes, 1,109,402 pairs. Raw-symbol match 0.997-0.999 a year 2021-25; 2026 is 0.88 because the frame ends 2026-10-28.
- **Prod is NOT point-in-time.** It is a full edge_replay re-run with today's definitions, and the setups were built and selected on 2021-26.
  - "After a bad year → better" is partly mechanical there.
  - So PROD is descriptive, with a total-preserving permutation null. The user approved this change before the seal.
- **Knowability:** a month's states use only fires whose h20 exit close is dated before the month's first day. Entry is the next open.
- **Guard:** fires with a one-day |log close step| > 0.35 on t−20 … t+21 are excluded.
- **Seen:** CONTRA_SETUP_V1 used the hist years for the time-series (within-setup) contrast. This cross-sectional same-day statistic was never computed.

## Question / rule
- **COLD setup** = its trailing-12-month market-excess ≤ 0 (≥ 20 matured fires). **WARM** = > 0.
- **Ticker-day class:** COLD if only COLD codes fire on it, WARM if only WARM. Mixed days are excluded.
- **Contrast:** inside day × price band × ATR quintile cells, mean M(COLD) − mean M(WARM).
  - dayΔ = the day's mean over cells.
  - Δ = mean over days.

## Test (k = 1, α = 0.05 one-sided)
- **First test:** hist MINE 2005-12 Δ < +0.19 → STOP.
- **SUPPORTED:** hist VERIFY 2013-21 Δ ≥ +0.19, block bound > 0, ≥ 200 days, ≥ 6/9 years positive.
- **WEAK:** ≥ +0.095 and day bound > 0.
- Otherwise NULL.

## Controls / descriptive
- **Placebo:** circular shift, 1000 times.
- **Variants:** same day only (no cell); liquid-500 only; Book60; L = 6 / 24.
- **PROD 2022-26:**
  - the day-level Δ;
  - a month-level Δ against a permutation that keeps every code's total — the selection-induced part.
