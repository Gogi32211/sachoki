# RHYTHM_V1 — does a stock have its own pivot rhythm? (sealed 2026-10-29, before any outcome)

User hypothesis (2026-10-29): every stock has its own rhythm; some stocks share a rhythm, phase-shifted; one coefficient
stretches / shrinks the motion so the pivot spacing in bars changes (as `a` in y = a·x²). Plan approved by the user the same day.

Formally: price_A(t) ≈ shape(t / τ_A + φ_A). τ = the stock's time scale (bars per swing), φ = phase.

## Key fact the test is built on
With the fixed 3-3 Williams rule, the spacing of pivots in BARS under a random walk does not depend on the stock's volatility
(price scale does not move pivot positions). So there is a universal null spacing; any stable per-stock deviation is structure
(trendiness / mean reversion / a real cycle such as the quarterly report).

## Data
3-3 pivots recomputed from the bars of each atlas series (same sources, dedup and pivot rules as the builds / pivot_distances.py; all bars, liquid or not).
Interval = bars from the previous pivot of the same side (low→low, high→high), assigned to the era of the later pivot.
Per stock and window: τ = exp(mean log interval), low and high intervals pooled; a stock-window needs ≥ 20 intervals.
Every series is cut into its test-retest windows and pivots are found INSIDE each window (real and null by identical code).
Covariates per stock-window: mean ATR% (true range / close), log mean dollar volume (close·volume) and the tie share (share of bars
whose low equals the previous bar's low or whose high equals the previous bar's high — equal prices create adjacent pivots, a tick
property, not a rhythm); each computed on the bars the τ came from (real bars for real, shuffled bars for the null).

## D1 — deciding first test (only this is run now)
Test-retest windows: 1D E2 (2013-21) vs E3 (2022-26) · 1H E2 vs E3 · 1W E1 (2003-12) vs E2 (2013-21) (1W E3 too short: ~24 lows).
Statistic: Spearman ρ over stocks of τ(window 1) vs τ(window 2), computed on rank residuals after regressing out the three covariates of the same window (ρ_partial); raw ρ reported too. 95 % CI: stock bootstrap, 1,000 draws.
Null: the same pipeline on each stock's bars shuffled WITHIN each window (bar = (ln C/C₋₁, ln H/C₋₁, ln L/C₋₁), order permuted,
path rebuilt from the first close, ending at the real last close; 3 seeds, averaged) — keeps the bar-shape distribution, destroys
time structure (ties are not reproduced, hence the tie-share covariate). Δρ = ρ_partial(real) − ρ_partial(null).
Verdict per TF (thresholds fixed now):
- **STOP (rhythm = noise)**: ρ_partial(real) < 0.20 or Δρ ≤ 0.05
- **CONTINUE**: ρ_partial(real) ≥ 0.20 and Δρ > 0.05 → main test M is sealed (separate SPEC addendum, before running it)
- **STRONG**: additionally Δρ ≥ 0.30
The programme continues only if 1D and 1W both CONTINUE (1H reported).
Interpretation probe (report only, no verdict): ρ_partial after also regressing out the window's lag-1 return autocorrelation
and 5-bar variance ratio (trendiness). If τ's stability vanishes here, "rhythm" = trendiness / Hurst, not a cycle.

## M — main test (outline; details sealed only if D1 continues)
Hazard of the next pivot by bars since the last pivot, pooled vs normalised by the stock's own τ (bands 0.5τ / 1τ / 1.5τ / 2τ),
τ estimated only from the past; does it add to the atlas P(LL) (ΔAUC, per era)? Controls: shuffle null, ATR- and Hurst-matched,
earnings windows removed (SEC dates, stage 0). Bar: ΔAUC ≥ +0.01 in both eras, 1D and 1W same direction.
Groups (shared τ, phase): only after M; cluster membership must persist into the next era.

## Ledger
k = 3 (D1 on 1D / 1H / 1W). Descriptive only, no trading claim. Research findings are not Brain vetoes.
