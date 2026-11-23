# SECTOR_ETF_SHORT_V1 — sealed 2026-11-23 (k = 3, α = 0.0167)

**Question.** When a sector / industry ETF breaks down out of its own daily 🏛 TR box (SOW), does a short make money after
ETF costs, and beat shorting the same ETF on its other days? Claimed side: short profitable.

**Data.** Massive grouped daily (split-adjusted) → 32 ETFs: 11 SPDR sectors + 21 industry ETFs (list in spec.json, fixed
in the plan before the data was opened). GDX < 2006-05-22 and IHI < 2006-05-05 dropped (reused tickers). Eligible = ≥ 250 bars.

**Arms.** S1 short at the next open after the SOW breakdown bar · S2 after the first failed retest of the broken floor
(≤ 15 bars) · S3 = S1 with SPY < EMA200.

**Measure.** Book short mirror (15 bp per side, +15 % hard stop, ATR×12 trail clipped 15–60 %, 60 bars) minus carry
(borrow 0.5 %/yr + dividend 2 %/yr). Base = the same ETF's other eligible days in the same window.

**First test.** MINE (2004-12) mean short < 0 → STOP.

**Bar.** SUPPORTED = mean ≥ +0.5 % (MINE+VERIFY) · block bound > 0 · Δ-vs-base block bound > 0 · MINE and VERIFY > 0 ·
≥ 12/18 years positive · max year share ≤ 25 % · ≥ 15 ETFs · max ETF share ≤ 25 %. WEAK = ≥ +0.3 and day bound > 0.
HOLDOUT 2022-26 descriptive.
