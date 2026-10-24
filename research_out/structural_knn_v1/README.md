# STRUCTURAL_KNN_V1 — REJECTED

**Question.** We searched history for market states that look structurally like today's. Do those analogs predict anything the existing Edge setups, ⚖️ ev_n and the market regime do not already capture?

**Answer.** No, not at a level that matters. All six pre-registered tests failed. The verdict under the sealed rules is **REJECTED**.

This verdict applies to this implementation and target only:
- 8 cross-sectional percentile features;
- equal weights;
- K = 100;
- Book-exit adj as the target.

**Seal and timeline.**
- **Seal:** `8478fc6cb015d6c8`. The spec was committed in `6c51755` before any computation.
- **First run:** hung in the kNN-C placebo and produced no outputs (`run_aborted_placebo_hang.log`). Small admissible pools are about 100-200 rows, for example earnings × regime in 2022. There, sampling 100 neighbours *without replacement by rejection* almost never succeeds: P(no duplicate) ≈ exp(−K²/2na).
- **Fix:** pools under 5,000 rows now take the K smallest of na uniform random keys, which is an exact uniform subset without replacement. This is an implementation fix. The spec, the parameters and the seal are unchanged, and no result had been seen.

## Data

| | n |
|---|---|
| Edge-board fires in the pool (liquid, complete features) | 545,031 |
| Fires in the decision window 2022-07 → 2026-07-20 | 487,253, all predicted (no NO_PREDICTION) |
| MAIN (2024-01 → 2026-07-20, *explored* data) | 314,642 fires · 635 days |
| MINE sign check (2022-07 → 2023-12) | 172,611 |
| Control decision set (T3/T4) | 49,294 bars |

The temporal-integrity checks passed:
- Features recomputed on history truncated at the decision date match the stored values.
- Every neighbour's date is at least 61 sessions before the decision.

## The six tests

k = 6. Each test is one-sided with α = 0.05/6. The bound reported is the day-clustered 0.83rd percentile.

| Test | Statistic (MAIN) | Lower bound | Economic | MINE | Years 24/25/26 | Placebo p99 | Drop top-10 | PASS |
|---|---|---|---|---|---|---|---|---|
| **T1** kNN-B adds over setup × ev_n | β = 0.123 | −0.024 | 0.25 pp (need 1.0) | **−0.063** | 0.13 / 0.19 / 0.02 | 0.073 | 0.038 | ✗ |
| **T2** kNN-C (same regime) | β = 0.072 | −0.082 | 0.15 pp | −0.154 | 0.18 / 0.13 / −0.15 | 0.081 | −0.018 | ✗ |
| **R** ridge, same 8 features | β = 0.317 | **+0.053** | 0.67 pp (need 1.0) | +0.264 | 0.59 / 0.95 / **−0.51** | 0.073 | 0.18 | ✗ (economic) |
| **T3** kNN on all bars, top decile | 0.46 % | −0.72 | ref. Edge 0.30 | 0.22 | 0.24 / 1.10 / −0.27 | 0.81 | −0.12 | ✗ |
| **T4** T3 with regime | 0.25 % | −1.01 | | −0.21 | 0.35 / 0.90 / −0.98 | 1.10 | −0.54 | ✗ |
| **T5** stop-out Brier vs setup × ATR-quintile | Δ = 0.0027 | +0.0004 | skill 1.35 % (need 2 %) | **−0.0022** | −0.005 / 0.007 / 0.008 | −0.021 | 0.0024 | ✗ |

## Reading it

- **kNN (T1/T2) carries almost nothing new.**
  - In MAIN the β is positive, but its interval crosses zero.
  - In MINE the sign is the opposite.
  - The economic size is a quarter of the bar.
  - Restricting neighbours to the same regime (T2) makes it worse.
  - It does not help at K = 50 (β 0.13) or at K = 200 (β 0.18).
  - Allowing only one fire per ticker per 10 bars: β 0.18, lower bound −0.08.
- **The same features, used linearly (R), do a little better than kNN.**
  - R is statistically positive in MAIN and in MINE.
  - It is 0.67 pp per trade inside setup × ev_n, below the pre-set 1 pp, and negative in 2026.
  - The kNN and ridge predictions correlate at only 0.30.
  - So the small amount of information sits in the features, and the *similarity search* adds nothing on top. Even the features fall short of the economic bar.
- **Risk (T5).**
  - The kNN stop-out probabilities are well calibrated: deciles 0.11 → 0.64 predicted against 0.13 → 0.59 realized.
  - But the simple baseline already knows most of this, because the ATR quintile carries the volatility. The skill is only 1.35 %, and the sign flips in MINE.
- **The return predictions are badly over-confident.**
  - Prediction deciles span −3.1 → +4.3 %, while the realized values span −0.2 → +0.8 %.
  - The ordering is weakly monotone, and that weak ordering is all the β measures.
- **Standalone (T3/T4).** The top decile of kNN across all bars beats neither the placebo nor the Edge average.

## What this closes

The "historically similar situations" line is now tested in its strongest form: structural state similarity, not candle shape. It adds nothing that matters beyond the existing setups and ⚖️.

Per the stop rules:
- No parameters will be re-tried.
- Nothing goes into the app or the Brain.
- DTW, matrix-profile and autoencoder variants are not worth building.

## Forward log

It keeps running as pre-registered.
- `backend/knn_fwd_log.py` runs every night and writes `data/knn_fwd/preds_<date>.parquet` once per session.
- The frozen model is `pool_frozen.parquet` (sha in `FORWARD_MANIFEST.json`; gitignored at 27 MB, kept on disk).
- The selftest matches the pool on 947 fires (max |Δ| 3·10⁻⁸).
- The read is due ≥ 2027-10-01. With a retrospective REJECTED, it mainly serves T5 and R. The user may switch it off.

Files:
- `spec.json` and `seal.txt` — the sealed design;
- `run.py` — the single computation;
- `RESULT.json` — all numbers;
- `run.log` and `run_aborted_placebo_hang.log` — the logs;
- `FORWARD_MANIFEST.json` — the frozen forward model.
