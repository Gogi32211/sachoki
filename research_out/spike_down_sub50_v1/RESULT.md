# SPIKE_DOWN_SUB50_V1 — 0/2 NULL (both first-test STOP)

Seal 8093d664abb7cbd6 · k = 2 · α = 0.025 · side + · cells year × $-vol q × ATR q × daily-RVOL q · 2026-11-21

| Test | MINE 2004-12 | VERIFY 2013-21 | pooled 2004-21 | block bound | day bound | years > 0 | HOLDOUT 2022-26 (descr.) | verdict |
|---|---|---|---|---|---|---|---|---|
| H1 SPK − NOS, Book60 M | +0.026 | +0.119 | +0.076 (median of diffs −1.89) | −0.077 | +0.019 | 11/18 | **+0.442** | NULL (first-test STOP, MINE < +0.10) |
| H2 SPK − NOS, 20-day M20 | −0.037 | +0.044 | +0.007 | −0.100 | −0.036 | 10/18 | **+0.341** | NULL (first-test STOP) |

n 811k spike rows / 4,462 days / 6,386 tickers (2004-21); 246 spike rows had no no-spike cell. 1m coverage of
down∧<SMA50 eligible rows 80 / 74 / 75 %; a spike is on **39-43 %** of covered condition days — a common event, not a rare one.

## Descriptive (2004-21 pooled Δ, HOLDOUT Δ) — Book60 M
| contrast | 2004-21 | 2022-26 |
|---|---|---|
| unmatched (year × ATR q) | +0.10 | +0.43 |
| year × $-vol q only | **+0.30** | +0.95 |
| year × $-vol × ATR (no RVOL) | +0.13 | +0.73 |
| sealed cells (+ RVOL) | +0.08 | +0.44 |
| share-rule spike (discovery definition) | +0.11 | +0.44 |
| tiers 20-50× / 50-100× / 100×+ | +0.05 / +0.11 / +0.14 | +0.38 / +0.47 / +0.67 |
| up day < SMA50 · down > SMA50 · up > SMA50 | +0.22 · +0.31 · +0.45 | +0.37 · +0.23 · +0.21 |
| bands <21 / 21-89 / ≥89 | −0.07 / −0.04 / +0.21 | +0.03 / +0.47 / +0.66 |
| top-20 tickers removed | +0.09 | +0.44 |

## Notes
- The 2022-26 effect replicates in its own era (HOLDOUT +0.44 / +0.34) but **not** on 2004-21: MINE +0.03, VERIFY +0.12 — an era effect.
- Most of the raw gap is ATR and daily RVOL: matching only on $-volume gives +0.30; adding ATR and RVOL leaves +0.08. The 1m spike mostly marks a more volatile / higher-volume day.
- Not specific to the down-day / sub-SMA50 cell: the other three cells show the same or larger small positive Δ (post-hoc, descriptive) — a generic "spike day" tilt, ≈ +0.1-0.4 in 2004-21 without a bound.
- Split-seam guard (dollar multiplier) vs the discovery share rule: same answer (+0.11 vs +0.08).
- Mean vs median: per-row differences have median −1.89 (Book60 fat tails), so even the pooled +0.08 is tail-carried.
