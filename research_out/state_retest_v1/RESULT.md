# STATE_RETEST_V1 — RESULT · STOP at T0 (state conditioning ≈ placebo)

Spec f31727e · run.py one run (91 s) · Book21 14.33 M eligible bars · 132 signals (coverage v1 86 %, v2 88 %, TZ 89 % of rows).
SPY state days 2004-26: BULL_LO 2,757 · BULL_HI 1,710 · BEAR_HI 954 · BEAR_LO 180 (unknown warm-up 220).

## T0 — deciding first test
| | value |
|---|---|
| eligible cells (≥ 100 in / out events in MINE and VERIFY) | 384 |
| selected (\|d_MINE\| ≥ 0.5 vs same signal out of state) | 134 |
| **replication rate** (same sign of d in VERIFY) | **0.552** |
| placebo (500 circular shifts) mean / p95 | 0.493 / **0.617** |
| placebo p-value | 0.21 |
| by state: BULL_LO / BULL_HI / BEAR_LO / BEAR_HI | 0.59 (39) / 0.48 (42) / 0.40 (10) / 0.63 (43) |

**R 0.552 ≤ p95 0.617 → STOP.** The main test (k = 40 cells) was not run, as sealed. Knowing the SPY state does not tell
which of the old signals will do better or worse than their own average, out of sample, beyond what a fake state
calendar does.

## Descriptive (not tests)
- All-bar A2 per state ≈ 0.000 in every window (the control is date-matched, so the state itself shifts nothing).
- Spearman of in-state A2 MINE → VERIFY ≈ 0.20-0.27 in the three common states — that is the signals' general quality
  carrying over, not a state effect; the out-of-state contrast d correlates only 0.06-0.12 (BULL) and 0.29 (BEAR_HI).
- BEAR_HI is the only state leaning the right way (replication 0.63, d-corr 0.29) — the same place REGIME_STYLE_V1 and
  SECTOR_STYLE_V1 found "oversold works in bear + high vol". Post-hoc, below the placebo bar as a whole.
- 42 / 384 cells keep the same sign at ≥ |0.5| in both MINE and VERIFY (both directions); listed in the run note — this
  count is not compared to a placebo and is not evidence. Edges end 2021-09-30 (no HOLDOUT).
- table.parquet: full 132 × 4 × 3 table (A2, n, days, d vs out of state).

## Reading
Signals do not switch on and off with the SPY trend × vol state in a way that repeats out of sample. Combined with
SIG_MEMORY_V1 (persistence tiny) and REGIME/SECTOR_STYLE (one slow ~2013 shift, bear + high vol favours oversold),
the "cyclical market" idea holds only as a coarse style tilt, not as a per-signal state gate. No Brain / UI change.
