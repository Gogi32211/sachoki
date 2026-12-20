# CONE_CAL_V1 — calibrated 20/30-session price cone (sealed 2026-12-20)

**Question.** For any stock, can we give a *calibrated* range for the close 20 and 30 sessions ahead? Direction is not claimed:
shape/analog direction tests (fractal IC +0.003, STRUCTURAL_KNN 0/6, REGIME_ANALOG 0/6) are closed.

**Data contract.** Standard stitched Book21 frame (audited, one row per ticker-day, renames stitched). Known issues and guards:
bad prints → HBook bad-window rule; corporate-action basis seams (574 known) → sensitivity run dropping windows with a 1-day
|log return| > ln 2; delisted series lose rows whose t+h is past the end → share reported (censoring biases the left tail low).
All features use closes ≤ t; the outcome is close t → close t+h.

**Methods.** A = normal with rv20, zero drift. B = HAR-like sigma blend (0.5/0.3/0.2 of rv20/60/120 variances) × walk-forward
empirical z-quantiles per vol bucket (fat tails, drift, vol-of-vol learnt from the past only). C = B per vol bucket × state
(drawdown from 52-w high × above SMA200 × price band), fallback to B below 2,000 training rows.

**Windows.** Walk-forward tables (training = rows whose t+h < 1 Jan of the forecast year). MINE 2005-12 · VERIFY 2013-21 ·
HOLDOUT 2022-26 descriptive.

**First test (STOP).** B's MINE 80 % coverage outside 78-82 % at h=20 or 30.

**Tests.** H1_CAL coverage (VERIFY ±2 pp for 50 % and 80 % bands in every vol bucket, both h; ≥ 14/17 years ±4 pp) →
CALIBRATED / PARTIAL / FAIL. H2_FAT (B beats A on pinball) and H3_STATE (C beats B), k = 2, α = 0.025, block bound on day means.

**Bar.** Cone goes into the app only if CALIBRATED (and after the user's ✅ for the UI).
