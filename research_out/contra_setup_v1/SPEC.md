# CONTRA_SETUP_V1 — trade a setup only after its bad trailing year (sealed, Protocol v3)

## Data contract (features.out, 2026-12-10)
- **Fires:** edge_hist_v1/fires.parquet — 76 setups, 4,189,825 fires, 2004-01-02 … 2021-09-30. 0 duplicate (setup, ticker, d).
- **Join:** Book21 via rows_of("series"), match 1.0 every year. Book21.ok share 0.93 (0.905-0.956 by year). Liquid-500 = 24 % of ok fires.
- **Knowability:**
  - Edge fires are causal at the fire bar. 🧱OB joins at j+3 (edge_hist_v1/run.py ob_causal, after the OB_LOOKAHEAD fix).
  - The monthly state uses only fires whose h20 exit close is dated before the decision day.
  - Entry is the next open.
- **Guard:** fires with a one-day |log close step| > 0.35 on t−20 … t+21 are excluded.
- **Independence:** the hypothesis came from P89 arms (P89_FOLLOW_V1). No Edge setup is a P89 arm. The years overlap, so a market-wide reversal factor would show in both — that is the claim tested.
- **No HOLDOUT:** hist fires end 2021-09-30.

## Question
Does trading each Edge setup only in months after a bad trailing-12-month market-excess result (≤ 0) beat the same setup in the
months after a good one? All 76 setups are in.

## Test (k = 1, α = 0.05 one-sided)
- **Δ** = equal-weight mean over setups of mean M(ON) − mean M(OFF).
  - M = h20 − the same-day mean of Book21.ok bars.
  - A state needs ≥ 20 matured trailing fires.
- **First test:** MINE 2005-12 Δ < +0.19 → STOP.
- **SUPPORTED:** VERIFY 2013-21 Δ ≥ +0.19, block bound > 0, ≥ 200 days, ≥ 2/3 of setups ON > OFF.
- **WEAK:** ≥ +0.095 and day bound > 0.
- Otherwise NULL.

## Controls / descriptive
- **Placebo:** circular shift, 1000 times.
- **Always-trade** mean.
- **Plateau:** L = 6 / 24.
- **31 families** as arms.
- **Book60** outcome under the h20 states.
- **Liquid-500.**
- Per setup, per year.
