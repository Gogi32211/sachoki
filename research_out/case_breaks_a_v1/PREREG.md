# CASE_BREAKS_A_V1 — pre-registered screen of the 10-ticker case-study observations on A-tickers only

Written and committed BEFORE any outcome on A-tickers is computed (2026-12-13).

**Why A-tickers only.** The user asked not to spend the whole history on this exploratory check. Sample = tickers whose
symbol starts with "A" (app DuckDB `bars`, all universes), **AMD excluded** (it was one of the 10 case tickers the
hypotheses were formed on). Every non-A ticker stays untouched for a later sealed confirmation. This is a SCREEN
(descriptive, k = 6, no alpha claim); a hypothesis that survives here earns a sealed test on non-A tickers.

**Events.** Up-breaks exactly as in the case studies (scratchpad rgti.py): LuxAlgo upper trendline break (`tl_lines`,
first close above) and drawn ▭ up exits (`box_causal`). Same ticker + same date TL and BOX → one event.
Status within 20 bars: RETEST (from b+2 low ≤ level + 0.25 ATR, close > level), FAIL (close < level − 0.5 ATR),
NONE (neither). Eligible: break date 2022-01-03 … data end, close ≥ $8, avg20 dollar volume ≥ $3 M.
Outcomes: r20, r60 = close-to-close % from the break close; **r20x / r60x = minus SPY's return over the same bars**
(removes the market regime). max20 = best high in 20 bars.

**Features (all known at the break close).**
- drop = lowest daily return over the 5 bars before the break (b−5 … b−1).
- ev = max ⚖️ ev_n over b−5 … b (data/evidence.parquet, the live definition).
- ext = (close_b − close_{b−60}) / ATR14_b.
- explosive = dist ≥ 1.4 ATR ∧ vol_x ≥ 1.5 (EXPLOSIVE_BREAK_V1 definition); event = break on an earnings reaction day
  (earnings date E = b or E = previous trading day; studio earnings_dates.json ∪ hist json).
- vol_x = volume_b / mean(volume b−20 … b−1).
- uptrend = close > EMA200 ∧ EMA50 > EMA200 at b.

**Hypotheses (claimed side; comparison = all other eligible breaks).**
- H1 veto: drop ≤ −4 % ∧ ev ≥ 4 → lower mean r20x. (Secondary, reported only: ATR-scaled drop ≤ −2 × ATR14/close.)
- H2 booster: drop ≤ −4 % ∧ ev ≤ 3 → higher mean r20x.
- H3 veto: ext ≥ 4.5 → lower mean r60x (r20x reported).
- H4 veto: explosive ∨ event → lower mean r60x; give-back (max20 − r60) reported.
- H5: quiet (vol_x < 1) → lower FAIL rate than loud (vol_x ≥ 1.4).
- H6 booster: uptrend → higher mean r20x and r60x.

**Reading rule (fixed now).** Difference of means (group − rest) with a 95 % CI from a calendar-month cluster bootstrap
(2000 reps, seed 20261213). HOLDS = claimed sign and CI excludes 0 and group n ≥ 30; DIRECTION = claimed sign, CI
includes 0; REVERSED = opposite sign. Also shown: medians, % positive, NONE/FAIL rates, per-year sign for H1/H3/H6.
