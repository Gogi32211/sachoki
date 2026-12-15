# CROWD_13F_V1 — institutional crowding from 13F (sealed 2026-12-15, Protocol v3)

## Data contract
- events.parquet: 23,715 rows · 1,414 tickers · 53 event days (2013-08-15 .. 2026-08-17) · 0 duplicate (sym, d) · PASS with warnings
- WARN thin 2013 → only 2 event days (13F structured data start with 2013Q2 reports); MINE starts 2013-07.
- Knowability: 13F for period P is due P + 45 d; event day t = first trading day strictly after P + 45 d; Book21 enters next open.
- Mapping (point in time): CUSIP → issuer CIK by normalised-name vote vs Form 3/4/5 issuer names; symbol = the CIK's Form 3/4/5
  trading symbol in the 4 quarters up to t; joined on raw sym + date. Keeps delisted issuers (OpenFIGI alone covered 52-79 %
  and lost acquired names → survivor bias). Fallback OpenFIGI current ticker (7 %). PIT vs OpenFIGI agree on the chain 99.4 %.
- Coverage of liquid-500 rows per event day 0.876 .. 0.965 (rule ≥ 0.85 everywhere → met). Keys ending before data end 98.8 % (not a survivor set).
- Holder counts only (shares/value not used: 2023 value-unit change, 2026Q2 share-unit errors). sf = holders / filers.

## Review fixes (applied before sealing)
1. Identity first: per (issuer CIK, period) only the top-vote CUSIP may carry the PIT match; PIT rejected when OpenFIGI maps the CUSIP to another chain (381). (Before: Dow's CUSIP sat on GS 2014-17, iShares on BLK, SPDR on STT.)
2. A CUSIP switch resets `run` and leaves Δsf empty.
3. Only 13F filings dated ≤ event day count (16,030 late filings dropped); one filing per (CIK, period) across zips.
4. H1 control = events with run ≥ 8 (where H1 could fire).
5. Symbol window = the 4 quarters before the quarter of t; ETF/fund chains excluded.

## Hypotheses (k = 2, α = 0.025 one-sided)
- **H1 (veto, −)**: record crowding — ≥ 8 prior consecutive quarters, sf ≥ max of previous 8, sf ≥ 1.2 × sf 4 quarters back. Control: measured events without H1 in the cell.
- **H2 (booster, +)**: top quintile of Δsf (quarter on quarter) within the event day. Control: the other has-Δsf events in the cell.
- Cell = event day × ATR quintile × price band, ≥ 3 controls. Outcome = Book21 market excess M (%).

## Windows
MINE 2013-07-01..2019-12-31 · VERIFY 2020-01-02..2023-12-29 · HOLDOUT 2024-01-02..2026-12-31 (descriptive). Purged: the 60-bar horizon must end inside the window.

## First test / bar
- MINE: H1 ≤ −0.25, H2 ≥ +0.25, else STOP.
- SUPPORTED: VERIFY |x| ≥ 0.19 on the claimed side, block bound (event-day blocks, mean 2 quarters) beyond 0, beyond placebo p95 (200 within-day permutations).
- WEAK: ≥ 0.10 and day bound beyond 0. Else NULL.

## Known weakness
About 25 MINE event days (H1 only from 2015-08) and 16 VERIFY days. Quarter-clustered bounds are wide.

## Descriptive
HOLDOUT, by year, by band, plain % 1/5/10/20/60 d, and the 10-bar ±1 ATR first touch.
