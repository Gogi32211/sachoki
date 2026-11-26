# LIQ_GRAB_X_V1 — sealed 2026-11-26 (Protocol v3, k = 2, α = 0.025)

Inside LIQ_GRAB_V1 key-level grabs (pierce ≤ 0.5 ATR of a ≥ 2×-tested 25-bar low, close back above):
- **H1 volume:** grab bar volume ≥ 2× the prior 20-day mean − the rest, side +.
- **H2 1H reclaim:** the first 1H bar that pierced the level already closed back above it − reclaimed later that day, side +
  (2004-21 1H store, basis-scaled, 88 % coverage; no HOLDOUT).

First test per hypothesis: MINE difference < +0.19 → STOP. SUPPORTED = pooled ≥ +0.19, joint block bound > 0, positive in
MINE and VERIFY, claimed arm M > 0 in both, ≥ 200 days / 100 tickers per arm. WEAK = ≥ +0.095 with day-cluster bound > 0.

Seen before: LIQ_GRAB_V1 / BOS outcomes; coverage and shares only for these splits (features.out). Expected NULL.
