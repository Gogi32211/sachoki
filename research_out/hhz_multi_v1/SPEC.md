# HHZ_MULTI_V1 — sealed 2026-11-12 (k = 2, α = 0.025 one-sided)

**Question.** Every unbroken HH zone is kept, including old ones, for up to 500 bars. Buy the held retest of a broken zone. Does
it pay when **no** unbroken HH lies within 3·ATR above (clear sky)? Is it better than the same retest with an old HH within 3·ATR
overhead?

**Zones.** Per-zone rules are those of HHZ_RETEST_V1. In addition: old zones are kept, a new HH inside an unbroken zone is not a new zone, and there are at most 25 zones per chain. This equals Pine `261112_HHZ_RETEST` v2.

**Tests.**
- H1 = retest ∧ clear3: M > 0.
- H2 = retest clear3 − retest overhead3.

**First test.** MINE < +0.10 → STOP.

**Bar.** Protocol v3, as in HHZ_RETEST_V1 (difference test for H2).

**Power.** MDE: H1 0.19, H2 0.27.

**Seen before.** HHZ_RETEST_V1 0/3 (one-zone version). "Nothing overhead" is close to the 52-week-high factor; the Fama-MacBeth control dd60 reports it.

**Action.** Nothing changes live.
