# BASE_RETEST_V1 — base → breakout → retest, steps 2-3 (plan fixed before any outcome is read, 2026-12-03)

User 2026-12-03 (VEEV 2026 and NTAP Feb-Apr 2026 examples): "breiqautis retestis kargi daWera". The user asked for a
5-step plan and approved it with "ki, daiwye". This file fixes steps 2 and 3. Step 4 is a separate 5-line sealed plan for the user's ✅.

## What is already closed (do not re-test with new knobs)
- **SHELF_BREAK_V1** (0/3). Heavy-volume ceiling attack / break / retest, MINE −0.64 / −0.53 / −0.42. The sign flips in VERIFY (+0.43 / +0.84 / +0.92). Medians are negative.
- **SPIKE_RETEST_V1** (0/3).
- **ZONE_BREAK_FEATURES_V1** (descriptive):
  - HV-zone breakouts lose.
  - Vetoes: zone > 11.5 % wide, price ≥ $89, close > 2.7 % above the top, ATR q5.
  - The forward veto ZONE_BREAK_VETO_FWD_V1 is sealed.

The new question is narrower:
- Which **retest** of a **long accumulation base** (the Bases definition, not a heavy-volume shelf) differs from the others?
- And is the retest a better entry than the break bar?

## Step 2 — detector (`detect.py`, no outcomes)
- **Frame:** Book21 STITCHED (`/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet`, 2003-09 … 2026-10-28), sorted by (ticker chain, d). Event rows are the frame's own row numbers, so the Book21 join is exact.
- **Universe:** every chain that was in the point-in-time top-1000 by $vol (close × avg_vol_20d, close ≥ $5) on at least one day. Each event carries `L500` / `L1000` flags for its own day; liquid-500 is the first-pass read, full liquid-1000 is robustness.
- **Base:** `bases_frozen.py` is an exact copy of `backend/ai_journal/bases.py` as of 2026-12-03 (sha16 f900fafa4cc6cd75). `_base_at(t)` uses bars ≤ t; pivots need k = 3 right-hand bars.

### Causal walk, one bar at a time
The app's `for_ticker` merges later detections into earlier boxes, so a break that later failed into a wider base disappears from the app's history. That is a survivor bias. The research walk never revises a past event:
1. **Detection:** every 3rd bar (as the app). A detection joins the current group if the group has not broken yet and the boxes overlap ≥ 50 % of the shorter one. The group box = the longest box seen so far. The inner box = `_inner` of that box carried to the latest detection.
2. **A group is in force** at bar i only if it was detected at some t with i − 3 ≤ t ≤ i − 1.
3. **Break events at bar i** (once per group):
   - `OUTER_BREAK`: close > ceiling + ½ATR.
   - `DOWN_BREAK`: close < floor − ½ATR. Recorded, not studied here.
   - `INNER_BREAK`: close > inner-box high + ½ATR while still ≤ ceiling + ½ATR. This is the user's NTAP Feb-Apr scale.

### After a break (level = ceiling or inner high), tracked 60 bars
- **away** = a later high ≥ level + 1.5 ATR. Until then no retest can count (same rule as the app).
- `RETEST1` / `RETEST2`: the first bar of the 1st / 2nd retest episode. A retest bar has low ≤ level × 1.03 and close > level; episodes are > 5 bars apart.
- `FAIL`: the first close < level − ½ATR. Tracking of retests stops there.
- `RECLAIM`: after a FAIL, the first close > level + ½ATR within 20 bars.

### Features stamped on every event (bars ≤ event bar only)
- **Base:** age, height % / ATR, floor and ceiling touches, inside share, drift, inner ratio, recent ratio, down / up excursions (shakeouts), vol_dry, absorb / supply episodes.
- **Break bar:** gap, close location, volume × avg20, distance past the level (% and ATR), return over the 20 bars before.
- **Retest:** bars since the break, depth (low / level − 1), the bar's own close location and volume ×.
- **Flags:** seam inside the base window (|log open / prev close| ≥ log 3) and right-edge (60-bar horizon past the frame end).

### Two scales, families, reclaim (added 2026-12-03 after the 3-chain calibration, BEFORE any outcome)
- **Scale L** = the app's Bases (max_len 300). It does not see the user's NTAP Feb-Apr box: the 2025-05 … 2026-05 base (98-119.7) is longer.
- **Scale S** = the same detector with max_len 120. It finds NTAP 95.7-107.4 (75 bars), break 2026-04-21, retest 04-23.
- **Family:** a group that re-forms within 60 bars of a broken group and overlaps it ≥ 50 % keeps that family id. Each break raises `fam_seq`; VEEV 2026 re-broke 5 times on a rising ceiling.
- **Atlas primary events** = fam_seq 1 and its own tracker. Later re-breaks are reported separately. L and S events with the same (chain, d, type, level) count once.
- **After a RECLAIM** retest tracking restarts (away required again, 60 bars), flagged `after_rec`. VEEV 2026: break 06-01 → fail 06-05 → reclaim 07-01 → retest 07-09 → 07-22.

### Contract (`contract.py`, before any outcome)
- No duplicate (chain, d, type).
- **Causality self-test:** re-run the walk on data truncated at the event bar for a random sample of 300 events. It must reproduce the same event: same type, same level within 1e-9, 100 %.
- **Calibration:** VEEV 2026 (base Jan-Jul, break 07-31, retest 08-04 in the app) and NTAP 2026 (outer break 05-21; inner break late April) must show up. Report the dates found.

## Step 3 — atlas (`atlas.py`), MINE 2004-01-02 … 2012-12-31 ONLY
- **Outcome:** Book21 (entry open[t+1] + 15 bp, 15 % stop, ATR × 12 trail, 60 bars). Raw % is shown and market excess (A2 vs date × price band × ATR quintile) decides; purged `in_window`.
- **Per event type** (break, retest 1, retest 2, reclaim, for outer and inner, plus FAIL as a context row): n, days, tickers, mean / median A2, win %, years 2004-12, price bands (< $21 / $21-89 / ≥ $89), L500 vs L1000.
- **Within RETEST1:** feature bands (terciles cut on MINE) for every feature above, plus the Superchart context of the retest bar from the Analytics lake: TZ code / ↑ arrow, L34 / L46, CONSO, 🏆 RS age, ⚖️ ev, SPY regime.
- **EMA angle and turn** (added 2026-12-03 on the user's request, BEFORE any outcome):
  - EMA20 / 50 / 200 of the close, per chain, causal.
  - Slope = (EMA_t − EMA_{t−10}) / (10 × ATR14_t). Angle = atan(slope) in degrees, so 1 ATR per bar = 45°.
  - Turn = the bar where that slope changes sign. `turnN` = signed bars since the last turn: +n means rising for n bars, −n means falling for n bars.
  - Stamped on the event bar (retest) and on its break bar. Read as terciles and as the rising / falling / fresh-turn (|turn| ≤ 10) split.
- **Descriptive only.** VERIFY 2013-21 and HOLDOUT 2022-26 outcomes are NOT read in step 3. Step 4 picks ≤ 4 hypotheses from the atlas, and the user approves the 5-line sealed plan first.
