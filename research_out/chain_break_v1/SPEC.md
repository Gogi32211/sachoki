# CHAIN_BREAK_V1 — does an up break from a ⛓ chain of boxes beat an ordinary ▭ up break?

Sealed 2026-12-08 · protocol v3 · k = 3 · α = 0.0167 one-sided · seal = sha256(spec.json)[:16] · spec.json is the binding version.

## Data contract

- Frame: Book21 (stitched hist frame) 2004-01-02 … 2026-10-28; universe = point-in-time liquid-500 (top 500 bk.ok names by close × avg_vol_20d each day). Not a survivor list.
- events_1d.parquet: 31,374 rows, 1,929 tickers, 2004-01-02 … 2026-09-21, 0 duplicate (ticker, d). check_frame.py `--features`: **PASS**.
- events_1w.parquet: 6,188 rows, 1,236 tickers, 2004-06-18 … 2026-09-25, 0 duplicate (ticker, d). **PASS with 1 WARN**: thin 2009.
  - Answer: the 2008 crash broke the boxes, which need ≥ 40 weekly bars, so few 1W box exits exist in 2009. 1D 2009 is the busiest year (1,769 events), so this is not a feed gap.
- No outcome column in either table. Joins are by Book21 row index; no external source.
- Knowability:
  - A ▭ box and its chain are causal (`track_causal`, final rep known at the exit bar).
  - 1D event = the exit bar's close.
  - 1W event = the week's last session close.
  - Book21 enters at the next open.
- App parity, 2024-01 … 2026-10, vs `data/struct_chain.parquet`:
  - 1D: 98.2 % of store marks are found in the study; 86.0 % of study marks are in the store.
  - 1W: 59.9 % / 51.3 % on the first check. Explained by `diag_1w.py`: with the study cut to the store's 2021-06 history start it is 91.2 % / 97.8 %. Same detector; the store's history is short.

## Question
An UP exit from a ▭ box that is the newest link of a chain of ≥ 3 overlapping boxes (⛓ chips, Ultra "⛓ break up from a chain") vs an UP exit from a box with n ≤ 2. Side +.

## Hypotheses (base = same-TF up exits with n ≤ 2)
| | arm |
|---|---|
| H1 | 1D chain n ≥ 3, any trend |
| H2 | 1D chain n ≥ 3 and trend ↗ |
| H3 | 1W chain n ≥ 3 |

## Measure
M = Book60 raw % minus the same-day mean of all eligible bars. Δ = mean M (arm) − mean M (base). A2 Δ is reported, not deciding.

## Windows
MINE 2004-01-02 … 2012-12-31 · VERIFY 2013-01-02 … 2021-12-31 · DESC 2022-01-03 … 2026-10-28 (descriptive). Purge: Book21.in_window.

## First test (MINE, per hypothesis) — STOP if any of
- MINE Δ < +0.25;
- the arm is > 0.80 of all up exits of its TF;
- (H3) the 1W arm has < 100 distinct weeks in MINE.

## Bar (VERIFY)
- **SUPPORTED** — all of:
  - Δ ≥ +0.19;
  - joint stationary block-bootstrap bound > 0 at α (mean block 20 days, 5000 draws, seed 20261124);
  - the arm's own M > 0;
  - ≥ 200 days and ≥ 100 tickers.
- **WEAK** — Δ ≥ +0.095 and iid-day bound > 0.
- **NULL** — otherwise.

## Action
Nothing live changes.
- SUPPORTED → propose a ⛓ tooltip line + a forward seal.
- NULL → ⛓ stays a reading layer; the tooltip may say "tested, no edge" (UI change only with the user's ✅).

## Prior
▭↑ exits ≈ market. SHELF_BREAK, BASE_RETEST and ZONE_BREAK breakouts were all null or negative. Expectation: NULL.
