# CORE_SAT_V1 — SPY core + surviving-edge satellite (sealed 2026-12-18, k = 2, α 0.025)

**Goal:** beat SPY total return (user, 2026-12-17).

**Idea:** money sits in SPY. When a Coil-Floor, 🏆RS or 🕐DR edge fires on an eligible bar (Book21, as-traded universe), 5 % of equity moves into that stock (entry next open, Book exit) and returns to SPY afterwards. At most 10 positions, one per chain.

**H1 — trade level.** x = Book R2 − SPY TR over the same window (SPY open on the entry session → close on the exit session, dividends ex-dated in (entry, exit]).
- First test: MINE mean x < +0.5 pp → STOP.
- SUPPORTED: verdict_v2 SUPPORTED on MINE ∪ VERIFY, and both windows positive.

**H2 — account.** 50 random-order paths vs SPY TR.
- First test: MINE median-path excess CAGR < +1.0 %/yr → STOP.
- SUPPORTED requires all of:
  - excess ≥ +1.0 in MINE and VERIFY;
  - median maxDD not worse than SPY by > 5 pp;
  - excess above the placebo median (random eligible non-arm bars, same count per day, 50 paths).

**Windows:**
- MINE 2004-12;
- VERIFY 2013-21;
- HOLDOUT 2022-01..2026-10, descriptive (prod fires).

**Data contract:** fires.parquet has 487,062 rows, 0 duplicate (key, d) and PASS. 91.8 % of keys end more than 30 days before the data end; this is expected, because a fire list is not a panel. The join to Book21 is by raw symbol, then by series id; the test logs the match rate.

**Known weaknesses** (spec.json): the families were selected on 2004-21; overnight SPY between the signal close and the entry open is not earned; intraday stops are paired with the SPY close; stocks are price-only while SPY is total return. Every one of these biases works against the satellite, except selection.

**Review fixes before seal:** H1 downgrades to WEAK when a window is ≤ 0; no A2 in DRY; PROTOCOL_V3 switch refused; hist fires join series-first. Note: hist fires end 2021-09-30, so VERIFY's last quarter (2021-10..12) runs on prod fires (same families, app definitions).
