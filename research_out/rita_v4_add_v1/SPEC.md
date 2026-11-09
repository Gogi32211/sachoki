# RITA_V4_ADD_V1 — does RITA add to V4? (sealed 2026-11-09, Protocol v3, k = 3)

**Question.** At the same V4 score, do bars with a RITA **TEST / RC / CMP** code earn more (Book60, market-excess M2) than bars
with no RITA code on t-5..t? Booster side (+).

**Honesty.** The three codes were picked after seeing RITA_V1 under v3, and V4's weights were set in 2026-09/10. The history read
(2021-10 → 2026-11) can only **kill**; its best label is FORWARD_CANDIDATE. Only the forward read (events 2026-11-10 → 2027-08-31,
read ≥ 2027-11-30, frozen V4 weights `v4_weights_frozen.json`) can confirm.

**Measure.** Cell = day × V4 decile × price band × ATR quintile. Per event x = M2 − mean M2 of base bars in its cell; Δ = mean x.

**First test (STOP per code).** Δ on 2021-10..2023 < +0.10, or ≥ 80 % of the code's events in V4 decile 9.

**History bar.** FORWARD_CANDIDATE = Δ ≥ +0.19, block bound (α 0.05/3) > 0, ≥ 200 days, ≥ 100 tickers, both halves (2021-23, 2024-26) > 0.
WEAK = Δ ≥ +0.095 and day bound > 0. **Forward bar.** CONFIRMED = Δ ≥ +0.19, block bound > 0 (α 0.05/k_fwd), ≥ 150 days, ≥ 100 tickers.

Descriptive: raw arm/base %, size-matched placebo (500 draws), years, bands, V4 groups, top-20 removed, co-fire share.
Nothing changes in V4 / Brain from this study; a CONFIRMED code becomes a proposal for the user.
