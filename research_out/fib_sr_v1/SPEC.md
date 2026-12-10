# FIB_SR_V1 — are Fibonacci levels support / resistance? (sealed)

## Data contract (features.out)
- **H1:** 4.49 M retracement touches (370,450 on liquid-500 days, ~30-40 k per ratio). The shuffled null has 384,885.
  - Williams k=5 pivots are stamped on the confirmation bar (pivot-stamp lesson). A touch is known on its own bar.
- **H2:** 1.12 M dollar-level touches; 112,841 on liquid-500 days on or after the chain's last split (FIB 21,035 · ROUND 51,931 · ODD 39,875).
  - Book21 prices are split-adjusted. Before a later split the price on screen was different, so those touches are excluded.
  - The unadjusted share of liquid touches by year: 0.66 (2004) → 0.98 (2026).
- **Outcome (HOLD):** within 20 bars, +1 ATR from the level before a close 0.5 ATR through it. The touch bar's close must not already be through. Unresolved touches are excluded.

## Tests (k = 2, α = 0.025)
- **H1 bump** = the mean over 0.382 / 0.5 / 0.618 / 0.786 of hold(fib) − the mean hold of its two neighbouring placebo ratios (same swings).
- **H2** = hold(FIB$) − hold(ROUND$).
- **First test:** MINE < +2 pp → STOP.
- **SUPPORTED (VERIFY 2013-21):** ≥ +3 pp, day-block bound > 0, ≥ 6/9 years.
- **WEAK:** ≥ +1.5 pp and iid-day bound > 0.
- **Descriptive:** the hold curve real vs null, zone-to-zone travel real vs null, sides, FIB$ vs ODD$, money M, PROD.
