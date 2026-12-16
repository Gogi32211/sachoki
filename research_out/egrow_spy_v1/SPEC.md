# EGROW_SPY_V1 — sealed spec (account vs SPY TR, k = 2, α 0.025)

**Goal.** Beat SPY total return (user 2026-12-17). **Question.** Goal = beat SPY total return. Does a monthly book of the 20 liquid-500 names with the strongest recent earnings (H1: top SUE; H2: 3 consecutive YoY EPS gains, accelerating, top by EPS change / price) beat SPY TR after costs?

**Data.** earn_stage0_v1 earn_sue.parquet (XBRL EPS vs same quarter a year earlier, sd8; sue_primary), known from the reaction session; latest event ≤ 120 days. Universe: liquid-500 EVAL rows at the last EVAL session of each month (PIT, delisted included); SUE coverage ≈ 50 % of the universe from 2012. Prices: Book21 stitched frame (price-only, split-adjusted). Benchmark: SPY open→open + dividends (earn_e123_v1 spy_1d, e1_account_v1 spy_div).

**Book.** N = 20 equal weight, entry next open after month-end, exit next open after the next month-end (chain end → last close); empty slots = SPY; 10 bp/side on traded weight

**Windows.** MINE 2011-07..2016-12 · VERIFY 2017-01..2021-12 · HOLDOUT 2022-01..2026-10 (descriptive).

**First test.** each H: MINE excess CAGR vs SPY TR < +2.0 %/yr → STOP. **Bar.** SUPPORTED = MINE and VERIFY excess CAGR > 0, maxDD not worse than SPY by > 10 pp in either, block-bootstrap (6-month blocks) lower bound of mean monthly excess over MINE+VERIFY > 0 (α 0.025). WEAK = both > 0, bound ≤ 0. Else NULL.

**Descriptive.** HOLDOUT 2022-26 (AMD 2026 seen); by year book vs SPY; top-5 contributing names and the result with them replaced by SPY; H1 split by reaction up / down; H1 top 50; turnover; H1 / H2 with filed ≤ month-end; H1 with SUE ≤ 10.

**Origin.** user 2026-12-17: goal = beat SPY; AMD Apr-Jun 2026 (+180 % vs SPY +14 %) had 4 quarters of accelerating EPS growth and SUE 3.5 known on 04-01 (but fell −17 % on that report). Prior: QUALITY_POOL / OP (levels) STOP; E1 beats matched stocks but not SPY; E3a fragile. Earnings growth as a SPY-beating book never tested.

**Known weakness.** Stock returns are price-only while SPY is total return (handicap ≈ dividend yield of the picks). XBRL EPS is GAAP vs a year earlier, not vs analyst consensus. SUE coverage ~50 % of liquid-500; MINE starts 2011-07 (XBRL begins 2009, sd8 needs 8 quarters). Monthly windows: ~66 MINE / 60 VERIFY months → low power; block bootstrap on months. EPS is knowable from the 8-K release at the reaction session; ~10 % of picks use an XBRL value filed after the month-end (descriptive variant requires filed ≤ month-end). H2 often has < 20 qualifiers (empty slots = SPY → dilutes H2 toward 0); avg_names reported. SUE explodes when sd8 ≈ 0 (descriptive variant SUE ≤ 10). Names delisted between decision and entry are replaced by SPY. Turnover ignores SPY-slot changes.

**Review.** independent review 2026-12-17: no blocker (merge_asof backward ≤ month-end; sd8 causal; series join 99.9 % / rows_of ~100 % 2010-21; stock_ret and SPY TR mechanics checked; SUE coverage ≈ 49 %, median 240 names/month). Applied: filed ≤ month-end and SUE ≤ 10 descriptive variants; dividend window (a, b]; weaknesses stated.
