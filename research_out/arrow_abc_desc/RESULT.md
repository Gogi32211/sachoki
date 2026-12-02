# ARROW × ABC — descriptive, 2021-26 (not a sealed test)

User 2026-12-02, on AMD's 2026 base: "chvens ABC scoresac sheadare … tanxvedra saintereso iyos signalis gasazliereblad" and "es iqneb aRweriti iyos".

Bars scored by `data/row_score.parquet` (liquid mask), 1D arrows from `data/tz_arrows.parquet`. Outcome: 20-day return, excess vs the same-day mean of scored bars.

| arrow \ ABC A decile | 1-7 | 8-9 | **10** |
|---|---|---|---|
| no arrow (coded) | −0.04 | +0.34 | +0.46 |
| **1D ↑** | +0.39 | +0.68 | **+0.83** (median +0.49) |
| 1D ↓ | −0.21 | −0.21 | −0.08 |

**Same-day contrasts** (day-clustered bootstrap, 95 %):
- **A10 adds to ↑:** ↑A10 − ↑A1-7 = **+0.47** [+0.29, +0.63]. By year 2021-26: +0.45 / +0.78 / +0.29 / +0.22 / +0.39 / +0.57.
- **↑ adds to A10:** ↑A10 − no-arrow A10 = **+0.22** [+0.11, +0.34]. By year: +0.21 / +0.16 / +0.31 / +0.24 / +0.12 / +0.30.

**Reading.**
- The two measure different things and stack roughly additively. Both contrasts are positive in every year.
- A ↓ arrow cancels A10.
- A10 raises the size of the move, not the win rate (↑ ≈ 52.5 % either way).

**Caveats.**
- The arrows were chosen with 2013-26 seen, so 2021-26 is not clean for them. ABC's 2022-26 is out of sample.
- 20-day windows overlap.
- Hence a forward seal: ARROW_ABC_FWD_V1 (seal 00cbd1fce9b588fd, read 2027-12-31).
- Display: ★ on the 1D ↑ chip when A is in the top decile.
