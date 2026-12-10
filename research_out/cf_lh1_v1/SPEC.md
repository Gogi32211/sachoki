# CF_LH1_V1 — 🧊Coil-Floor between a lower high and its confirmation (sealed, Protocol v3)

## Data contract (check_frame.py on data/lh1_events.parquet, 2026-12-10)
- Size: 780,256 LH1 confirmations on 16,883 keys, 2003-10-10 … 2026-10-28. TEST = 254,415 events.
- Duplicate (tk, d_conf) rows: 0.
- Joins: hist 🧊CF 133,419 fires, match 1.000. Prod 🧊CF 37,002 fires, match 0.978. Other Edge: hist 1.000, prod 0.973.
- WARN — thin year 2003: warm-up rows. The windows start 2004-01-02.
- WARN — s2 constant: LH1 has no s2 (it belongs to LH2). Not used.
- FAIL — "outcome-like columns cf_win / oedge_win": the name contained "win". These are signal windows, not outcomes. Renamed to cf_in / oedge_in.
- FAIL — "price steps > 35 % on close": does not apply to an event table, whose consecutive rows are months apart.
  - Replaced by the same check on the 1D bars: 2.03 % of TEST events (arm 0.53 %) have a one-day |log close step| > 0.35 in conf−20 … conf+21.
  - Those are excluded (pre-registered guard). The unguarded result is reported.
- Knowability:
  - LH1 is known at its confirmation bar (conf).
  - 🧊CF fires on pivot+1 … conf are known at the conf close.
  - Entry is the next open (Book21).
  - The HOLD label of events.py is dropped.
- Universe: outside that day's liquid-500 and outside today's S&P 500. The CF × LH1 interaction was never looked at there; liquid-500 2004-26 was (MTF_PIVOT_V1).
- Era: 🧊CF was built on 2021-26, so 2022-26 is descriptive only.

## Question
At a 1D LH1 confirmation, when a 🧊Coil-Floor fired between the LH1 pivot and the confirmation, is buying at the next open better
over 20 sessions than at LH1 confirmations without Coil-Floor in the same geometry cell?

## Test (k = 1, α = 0.05 one-sided)
- **Arm:** TEST ∧ cf_in.
- **Base:** TEST LH1 without cf_in, in the same cell and the same window.
- **Cell:** s1 × dist tercile × size tercile × refd bins (distance to the HH, fine, with tail cuts).
- **Measure:** PC = M − the base cell mean M, where M = h20 − the same-day mean h20 of all TEST-eligible bars.
- **First test:** MINE mean PC < +0.19 → STOP.
- **SUPPORTED:** pooled 2004-21 ≥ +0.19, block bound > 0, VERIFY > 0, ≥ 200 days, ≥ 100 tickers.
- **WEAK:** ≥ +0.095 and day bound > 0.
- **Eras** are reported, never required.

## Descriptive
- Other-Edge-only LH1 vs the same base.
- Coil-Floor bought at its own fire.
- h5 / h10 / Book60.
- Liquid-500 (seen).
- The result without the guard.
- Price bands, medians, top-20 tickers out, HOLDOUT, Fama-MacBeth, forward power.
