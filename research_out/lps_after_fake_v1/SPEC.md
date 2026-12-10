# LPS_AFTER_FAKE_V1 — Wyckoff LPS after a fake box exit (sealed, Protocol v3)

## Data contract
- **LPS:** lake atom `T|🏛 TR|LPS` (tr_range.py). A swing low higher than the previous one and below the box middle, emitted on its confirmation bar — causal.
  - 117,407 atom rows, 116,976 mapped to Book21 (sym, d).
  - 114,776 ok events, of them 21,074 on liquid-500 days.
- **Fake exits:** FAKE_BREAK_V1 ▭ box exits (liquid-500 days), k ≤ 5. Known on the re-entry bar (exit row + k). Window t−40 … t−1, same series.
  - An exit on a day the stock was not in the liquid-500 is not in the table, so such LPS fall into the base. This mixes a few fakes into the base and biases toward 0.
- **Arms (liquid-500):** fake_up 1,796 · fake_down 2,192 · both 105 · neither 17,191.
- **Seen:** fake exits' own A2 (≈ market) was seen in FAKE_BREAK_V1. The LPS × fake combination was never measured.
  - HOLDOUT 2022-26 is descriptive: the TR engine and the boxes were built on 2021-26.
- **AMD 2026 check:** LPS 03-12 / 03-18 / 03-24 / 04-02 are all fake_down (the 02-05 spring).

## Tests (k = 2, α = 0.025 each)
- **H1:** LPS after a fake UP exit. **H2:** LPS after a fake DOWN exit.
- **Measure:** PC = M (h20 − the same-day liquid-500 mean) − the mean M of base LPS (no fake) in the same band × ATR-quintile cell and window.
- **First test:** MINE < +0.19 → STOP.
- **SUPPORTED:** pooled 2004-21 ≥ +0.19, block bound > 0 at 0.025, VERIFY > 0, ≥ 200 days, ≥ 100 tickers.
- **WEAK:** ≥ +0.095 and day bound > 0.

## Descriptive
- LPS vs the market.
- Held exits before an LPS.
- The fake exits at their own re-entry bar.
- h5 / h10 / Book60, bands, median, top-20 out, years, HOLDOUT.
