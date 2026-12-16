# STOCH2_W_V1 — the second weekly Stoch RSI up-cross (the user's CRM arrow 2)

Plan approved 2026-12-16 ("gauSvi marto 500 aqciaze, rom gvqondes testistvis kidev sxvebic"). Protocol v3, k = 2, α = 0.025, seed 20261124.

**Universe:** liquid-500 week-end rows only. Non-liquid names are deliberately left unseen for a later confirmation study.

## Data contract
- rows.parquet: 67,037 weekly up-crosses · 2,223 tickers · 2004-06-18 .. 2026-09-25 · 0 duplicate (tk, d) · PASS with warnings.
- WARN right-censoring (130-session horizon after 2024-03): the path must end inside the window (test.py).
- Weekly bars come from the Book21 stitched frame per chain, stamped on the week's last session. Entry is the next open.
- CRM check: the arm marks 2017-01-06, 2017-08-25 and others. div1 marks 2016-12-23, which is arrow 1.

## Arms
- **Up-cross:** K > D and K[−1] ≤ D[−1]. p is the previous up-cross in the same chain.
- **arm:**
  - kmin6[p] < 30;
  - j − p ≤ 16 weeks;
  - plow6[j] ≥ plow6[p].
- **ctl:** every other up-cross. The arm is 29 % of crosses.
- **div1 (descriptive, arrow 1):** plow6[j] < plow6[p] and kmin6[j] > kmin6[p].

## Tests
- **Cell:** day × ATR half × r60 tercile, with ≥ 2 controls.
- **H1:** x = M − the cell's control mean.
- **H2:** hit10 = the high reaches ≥ 1.10 × entry before the low reaches ≤ stop (6-week low), within 130 sessions. A session that touches both counts as a stop. x is in pp.
- **First test:** MINE H1 < +0.25 → STOP (gates both).
- **SUPPORTED:** VERIFY ≥ bar (H1 0.19 / H2 5 pp) & MINE > 0 & block bound > 0 & beyond placebo p95.
- **WEAK:** ≥ 0.10 / 2.5 pp and day bound > 0.
- **Windows:** MINE 2004-12 · VERIFY 2013-21 · HOLDOUT 2022-26.

## Known weakness
- The arm is common and repeats in uptrends.
- The CRM examples were seen (1 ticker).
- **Priors:**
  - OSC3_W_V1 0/2 (included Stoch K×D);
  - HIDDEN_DIV_V1 0/4;
  - RSI_CCI_DIV_V1 0/6.

## Review
Independent review 2026-12-16: no blocker.
- The DRY run now masks the real-outcome descriptives.
- Stop distance (ATR) is now reported.
- Known weakness: the H2 stop confound, delisting drop and bar-count gap.
