# RESID_DELTA_SHORT_V1 — sealed spec (Protocol v3, k = 2, α 0.025 each)

**Question.** Does residual 1m volume delta (hidden buying/selling not explained by the day's candle) at the close of t rank the next 1-3 sessions? Claimed +: hidden buying → higher. H1: 3 sessions o[t+1]→c[t+3]; H2: 1 session o[t+1]→c[t+1]. Executable entry at the next open.

**Data.** resid_z from resid_delta_v1/build.py --l500 (TV intrabar polarity on Massive 1m, regular session; residual vs causal 250-day OLS on candle features). Liquid-500 EVAL rows: 2,614,457 rows, 2727 syms, 2004-09-29..2026-10-02, median 480 names/day.

**Outcome.** Book21 stitched frame, same chain: r3 = c[t+3]/o[t+1] − 1, r1 = c[t+1]/o[t+1] − 1; valid = liquid, t+3 in chain, no bad-print window, |log r| ≤ 0.7. **Statistic.** daily Spearman rank IC over the day's rows (≥ 50 names) — cross-sectional, market move removed.

**Windows.** MINE 2005-01-03..2012-12-31 · VERIFY 2013-01-02..2021-12-31 · HOLDOUT 2022-01-03..2026-10-02 (descriptive).

**First test.** each H separately: MINE mean IC < +0.01 → STOP. **Bar.** SUPPORTED = VERIFY IC ≥ 0.01 & MINE > 0 & block bound > 0 & ≥ 12 of the 2005-21 years positive. WEAK = VERIFY ≥ 0.005 & day bound > 0. Else NULL.

**Descriptive.** HOLDOUT 2022-26 (short horizon unseen; 6-ticker 2025-26 charts seen); IC of raw 1m delta share and of our candle delta; overnight c[t]→o[t+1] IC (NOT executable from a close signal); top−bottom decile spread bp/day vs ~10 bp round trip; years, price bands, |z| ≥ 2 rows.

**Origin.** user 2026-12-16 after RESID_DELTA_V1 0/2 at the 60-day Book horizon — horizon mismatch (delta is minute information). Literature: daily order imbalance continues next day (Chordia & Subrahmanyam 2004). Short horizon never examined.

**Known weakness.** r3 overlaps across consecutive days (block bootstrap). 1m data stores were fetched split-adjusted Oct 2026; frame is the Book21 stitched frame (close agreement checked in RESID_DELTA_V1 review: median ratio 1.0000). Short-horizon reversal (bid-ask bounce) works against continuation at 1 day; H2 entry at the open avoids the close print. H2 uses the same valid rows as H1 (t+3 inside the chain, r3 filter). t+1 = next frame bar of the chain (rare missing bars stretch the horizon). Decile spread is descriptive and not restricted to ≥ 50-name days.

**Review.** independent review 2026-12-16: no blocker (timing: 1m ET session = frame day; OLS excludes t; outcome indices, purge, daily_ic verified against pandas Spearman on synthetic data). Applied: explicit ('rs','rr') label; α note; H2 shares H1's valid rows; t+1 = next chain bar.
