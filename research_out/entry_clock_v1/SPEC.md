# ENTRY_CLOCK_V1 — sealed 2026-12-13 (Protocol v3, k = 3)

**Question.** After a live-family Edge fire, should the entry day (b+1) buy something other than the open? The exit is identical (Book), only the entry price changes.

| policy | entry rule |
|---|---|
| P1 | limit at the open − 0.25 ATR; filled only if the day low trades through by 0.02 ATR; otherwise buy the close |
| P2 | the same at 0.5 ATR |
| P3 | buy the 10:30 price |

User-approved plan: "ki, daiwye".

**Measure.** Paired difference (policy − next-open entry) in percentage points of the Book exit return, on the same signal.
- Families get equal total weight.
- MINE 2004-12 + VERIFY 2013-21 (purged) decide; PROD 2021-26 is descriptive.

**First test.** MINE mean < +0.10 → STOP that policy.

**Bar.**
- SUPPORTED: mean ≥ +0.19 pp, block bound > 0, ≥ 200 days, ≥ 100 tickers.
- WEAK: mean ≥ +0.095 and day bound > 0.

**Guards** (from earlier traps):
- Touch-only fills do not count as fills; they are shown apart.
- The placebo runs the same mechanics on ordinary liquid-500 stock-days, on the same days.
- Both entries are on the same day, so the same-day market move is shared ("same clock").
- P0 must reproduce Book21 R2.

**Data contract** (signals.parquet, 947,258 rows):
- PASS: 0 duplicate (family | src | ticker, d) rows; no outcome columns.
- The `atr_b` warm-up WARN is irrelevant: ATR14 comes from the stitched frame, which has full history.
- 1.7 % of rows have a 1m day low above the official open. This is the opening print vs the first minute; the basis guard of 0.5 % on the open holds.
