# TZ_ARROWS_V2 BATCH — decision rule fixed BEFORE the batch (2026-12-02 09:40)

User 2026-12-02: "gaakete Z2 da aseve yvela Z satitaod, roca Z ebs morchebi miyevi T signalebs satitaod da yvela daamate shesabamisad …
chemgan damatebiti tanxmoba rom ar gWirdebodes shualledshi". Earlier the same day (Z5): "mainc gamikete isrebi … nu miblokav winaswar".

Per code (one at a time, order: Z2 Z3 Z1 Z7 Z1G Z11 Z12 Z10 · T2G T2 T4 T9 T1 T3 T5 T1G T6 T10 T12 T11), unchanged procedure:
1. `run_auto.py CODE` (auto |t| threshold, 2004-12 selection). If no threshold passes → `run_auto.py CODE --thr 2.5` (user-forced, exploratory).
2. `check_rs.py CODE [forced]` — descriptive RS / Edge decomposition.
3. `classify.py` assigns each side (↑ σ=+1, ↓ σ=−1) mechanically:
   - **PASSED** (normal arrow + sealed forward test, same design as TZ_ARROWS_V2_Z2G_FWD): auto selection passed (not forced) AND in BOTH
     2013-21 and 2022-26: n ≥ 300, σ·mean ≥ 0.19, σ·median > 0, σ·liquid-500 mean > 0 AND ≥ 9 of the 14 years 2013-26 with σ·Δ > 0.
   - **EXPLORATORY** (⚠️ label, no forward): not PASSED, but 2022-26 n ≥ 100 with σ·mean > 0 and σ·median > 0, AND the n-weighted 2013-26
     mean has σ·mean > 0.
   - **NONE** otherwise (numbers reported).
4. Applied to every code, including the ones done earlier today (Z6, Z2G, Z9, Z4, Z5; Z10 re-run with run_auto.py because its first pass
   used the older run.py). Check against earlier decisions: Z6 ↑ / Z2G ↑ / Z9 ↑ PASSED, Z5 ↑ EXPLORATORY, Z4 none, Z6 ↓ none — all
   reproduced; new: Z9 ↓ PASSED, Z2G ↓ EXPLORATORY.
5. App: rules exported with per-side status; tooltip generated from the result numbers; forward seals for PASSED sides not sealed yet.
Live rules for codes already sealed (Z6 ↑, Z2G ↑, Z9 ↑) keep their frozen families unchanged.

## Addendum 2026-12-02 13:45 — WEAK display tier (user, after the batch)
User: "gamochndes bevrgan ra problemaa … gamoachine es isrebi yvelaze sadac gqonda logikurad cota mainc" (show the arrows everywhere the
direction had at least a little logic; T2G ↑ on 38 % of T2G bars is fine). Added BEFORE recomputing, display only, no forward test:
   - **WEAK** (⚠️ სუსტი label): not PASSED, not EXPLORATORY, but n(2013-26) ≥ 100 AND the n-weighted 2013-26 mean (eras with data) has
     σ·mean > 0 AND at least one era (2013-21 or 2022-26) has σ·median > 0.
   - Sides with the mean on the wrong side, fewer than 100 arrow bars, or no arrow bars at all stay NONE.
PASSED / EXPLORATORY decisions are unchanged by this addendum.
