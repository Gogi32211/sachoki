# LIQ_GRAB_BOS_V1 — sealed 2026-11-26 (Protocol v3, k = 1)

**Question.** After a key-level liquidity grab (LIQ_GRAB_V1 definition), does waiting for a confirmation — a close above
the grab bar's high within 3 bars, before the grab low is taken out — beat buying the plain grab at the next open?

**Arms.** A = confirmed key grab, entry next open after the confirmation bar. B = plain key grab (LIQ_GRAB_V1 H1 arm).
H1: mean M(A) − mean M(B), side +, α = 0.05.

**First test.** MINE difference < +0.19 → STOP.

**Bar.** SUPPORTED = pooled 2004-21 difference ≥ +0.19, joint block bound > 0, positive in MINE and VERIFY, A itself
M > 0 in both halves, ≥ 200 days / 100 tickers. WEAK = ≥ +0.095 with day-cluster bound > 0. 2022-26 descriptive.

**Seen before.** LIQ_GRAB_V1 outcomes (plain grab +0.28, era-bound). Confirmation counts only (features.out).

**Descriptive.** Confirmed touch (confirmation without pierce), confirmed grab − confirmed touch, lag 1/2/3, bands,
median, top-20 removed, HOLDOUT.
