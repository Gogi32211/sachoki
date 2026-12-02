# TZ_ARROWS_INTRA · 15m — plan fixed before running (2026-12-03 00:10)

User 2026-12-02/03: "es isrebi gavaketot 15m taimfreimze da amiti davxuravt isrebis ambavs" → 5-line plan → "ki, daiwye".

The procedure is identical to the 4H / 1H run (`PLAN.md`: `build_intra.py` → `run_intra.py` → `classify_tf.py` → `phase_intra.py`). Only two changes:
- **Bars:** 15m, 26 a day, 09:30-16:00 ET. Sources: `hist_15m.duckdb` (2003-21) and `bars_from_1m/15m` (2022+). Contract: ≥ 95 % agreement with the stored `t_sig`/`z_sig`.
- **Universe:** the previous day's point-in-time **liquid-150**, not 500. 500 names would be ~73 M bars, too large for 16 GB; 150 names are ~22 M bars, the size of the 1H run.

Unchanged: outcome = 20 bars of the TF (≈ 5 hours); atoms = the previous day's daily marks plus `C:bin` (26 values); BATCH_RULE status; move-phase atlas; the comparison now covers six TFs. Nothing changes in the app until the user has seen the results. The run waits for the nightly update to finish.
