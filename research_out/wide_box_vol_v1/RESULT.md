# WIDE_BOX_VOL_V1 — 0/2 NULL (both first-test STOP)

Seal 09ef4a34b4b5fce0 (spec commit 88e1ba0). Book21 frame, L = 40. X = A2(SIG) − the same-month mean A2 of NOSIG events of the same entry type.

| | SIG share | MINE 04-12 | VERIFY 13-21 | HOLDOUT 22-26 | pooled | block bound | yrs + | verdict |
|---|---|---|---|---|---|---|---|---|
| H1 LOWER third | 6.8 % | **−0.26** | −0.29 | +0.04 | −0.28 | −1.05 | 8/18 | NULL (STOP) |
| H2 BREAKOUT | 38 % | **−0.07** | +0.25 | +0.49 | +0.10 | −0.21 | 9/18 | NULL (STOP) |

**Raw A2 (descriptive).**

| arm | MINE / VERIFY / HOLDOUT | medians |
|---|---|---|
| LOWER-third entries, all | +0.65 / +0.87 / +0.71 | −2.2 / −1.2 / −3.3 |
| LOWER, SIG | +0.25 / +0.48 / +0.70 | — |
| BREAKOUT, all | −0.42 / +0.18 / +0.39 | — |

**Notes.**
- **The signature makes the dip entry worse.**
  - udv-only: −0.36 / −0.94.
  - POC-only: ≈ 0.
  - L = 30 / 50: also negative.
  - FMB b −0.33 (t −0.5).
- **Breakout.** The udv part is + only from 2013 on (MINE −0.02, VERIFY +0.47, HOLDOUT +0.52). This is the same era flip as SHELF_BREAK and the "above EMA89" factor. FMB b −0.05.
- **Lower-third entries are positive in all 3 windows** as a group (+0.65 / +0.87 / +0.71, medians negative). This is POST-HOC and NOT tested. It is the known pullback-in-uptrend effect (project_entry_timing). It could only become a new sealed or forward test.
- **SIG ∧ dry-up on LOWER:** MINE +2.76, VERIFY +0.33, HOLDOUT −3.11. Small cells, noise.
- **MDE:** LOWER 1.86 (underpowered for a +0.5 effect); BREAKOUT 0.66.
