# GC_ZONE_UP_V1 — golden cross after a zone UP exit (sealed 2026-11-22)

**Question.** A first daily golden cross (EMA50 > EMA200) 0–25 bars after a zone-v2 UP exit — better than other golden crosses (H1)
and than non-cross days at the same distance after a zone UP exit (H2)? Side +. k = 2, α = 0.025.

**Origin.** AMD case look: GC ≤ 25 bars after a zone UP exit n 5, raw 60 d +29 % (4/5); other GCs n 9, +3.5 %. AMD excluded.

**First test.** VERIFY 2013-21 H1 Δ < +0.19 or n < 200 → STOP.

**Measure.** Book21 M (Book60 market-excess, next-open entry). Cells year × $vol quintile × ATR quintile × band (H2 + since_up bucket).

**Bar.** SUPPORTED = VERIFY Δ ≥ +0.5, block bound > 0, median > 0, drop-top3 > 0, ≥ 6/9 years, ≥ 60 days, ≥ 50 tickers.
WEAK = Δ ≥ +0.19 and day bound > 0. MINE reported, HOLDOUT descriptive. Full spec: `spec.json`.
