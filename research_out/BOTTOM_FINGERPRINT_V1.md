# BOTTOM_FINGERPRINT_V1 — which signals are concentrated at S&P 500 bottoms? (2026-10-12)

**Question (user).** Take S&P 500 names over 5 years, find the moments like V 2026-10-02 (a bar at a NEW 10-day low), and see which app signals are actually concentrated on the bars that become confirmed bottoms.

**Design.** Spec sealed `5c5f3f2e7ac824a3` (BOTTOM_FINGERPRINT_V1_spec.json), AMENDMENT_1 sealed `37a33889d58e9dca` (…_amend1.json), scripts in `bottom_fingerprint_v1/`.
- Universe `bars.universe='sp500'` (622 tickers incl. historical members, AMD absent from the signal frame), close ≥ $21, 2021-10-01..2026-10-09.
- Candidate = low[t] < min(low[t-10..t-1]) → **112,056 bars; 2,772 censored** (<20 forward bars, dropped) → 109,284 (MINE 52,071 ≤2023 · VERIFY 57,213).
- Label y1 = min(low[t+1..t+5]) > low[t] AND max(close[t+1..t+20]) ≥ low[t]+2·ATR. Label y2 (AMENDMENT_1) = same but ≥ **close[t]**+2·ATR — the move from where a close entry actually starts.
- lift = Σy / Σ(stratum base rate), strata pos20 quintile × ATR% tercile × year (+ (close−low)/ATR quartile in AMENDMENT_1). Day-clustered bootstrap, α = 0.05/183/2. PASS = CI lo > 1 ∧ ≥4/5 years ∧ ≥200 VERIFY fires ∧ no ticker > 20 %. k = 183 cells (every frame column with ≥300 MINE fires + CONF, 🔄+≥50, R2X, REV_ECHO, 6 composites). xbook (book60 path-sim) same-stratum diff reported alongside, descriptive.

## V1 read (as sealed): 85 PASS / 23 ANTI — and the magnitude audit that broke it
Top of the table was best_long ×2.24 (raw 72 %), bf_buy, sig_best_up, vbo_up ×2.10, prebreak_watch ×2.10, sig_eb_up, L3, bo_up … — **breakout signals on a new-low bar**, i.e. a giant green reversal candle. Audit: P(bottom) by (close−low)/ATR quartile = **0.088 / 0.140 / 0.228 / 0.440**; the top cells sit at a median 1.3–1.7 ATR above the low. The label was partly already achieved by the bar's own body. The ANTI list (Z1, Z2, Z2G, L5, DN1/2, sig_d2, VOL=W) is the mirror: heavy-close bars. V1 `result.parquet` kept unchanged.

## AMENDMENT_1 (declared after the V1 read, before any re-run): add the (close−low)/ATR quartile to the strata
| label | PASS | ANTI | survivors |
|---|---|---|---|
| y1 (low-relative) | 29 | 0 | coil_floor ×2.45 · prebreak_watch ×1.61 · best_long/bf_buy ×1.49 · 🎯Cluster ×1.46 · vbo_up ×1.42 · … · RTB-Base ×1.19 (all else ≤ ×1.35) |
| **y2 (close-relative)** | **3** | 1 | **🧊coil_floor ×2.64** [1.49, 4.09] n=378, 5/5 yrs, xbook **+7.09 pp** [+1.81, +11.48] · **prebreak_watch ×1.66** [1.45, 1.89] n=1,878, 5/5, xbook +0.34 n.s. · **RTB-Base ×1.21** [1.00, 1.41] n=4,701, 5/5, xbook +0.23 n.s. · ANTI **VOL=W ×0.80** |

Everything the V day showed ≈ 1.0 once the candle is held fixed (y2, VERIFY): R2X ×1.04 · 🔄+≥50 ×1.05 · REV_ECHO ×0.99 · CONF>0 ×1.09 [0.70, 1.62] · Zone-Retest&R2X ×1.04 · ECHO&ZR ×1.02 · T3RS&ZR ×1.30 [0.77, 1.76] n=201 · **R2X&CONF>0 ×1.77 [0.70, 2.40] n=133** (2025 ×1.9, 2026 ×2.1, xbook +3.0 n.s.) — under-powered, hypothesis only. 🔄+≥50 drops ×1.50 → ×1.05: 🔄+ is mostly the daily bar's close position, as recorded in the TURN% memory.

Notes: `conf_mine` in conf_oos/scored.parquet tops out at 8.12 (not the served CONF scale) → "CONF≥10" replaced by CONF>0. The opportunities family **ZRT** is a T5/R2L bar (0 overlap with R2X by construction), so the ZRT composites were empty and Zone-Retest was used. 🕐DR has no history store. The first anatomy audit's `gap1` column was wrong (SQL `lead()` ran before QUALIFY and hit the duplicate universe row); the study frame does not use SQL windows and is unaffected.

## Verdict
- **The bottom's fingerprint is CONTEXT, not a signal.** After holding the candle fixed, only three cells remain: a coil at the floor (🧊coil_floor — already a BUILT edge, and the only one that also pays), and two base-building states (prebreak_watch, RTB-Base) that find bottoms but do not pay. Weak-volume (VOL=W) new lows are the one anti-marker.
- The strong "signals at bottoms" seen on charts (best_long, BO↑, L3, P55, FLY, T4 …) are the reversal candle itself; the candle is where the information is, and the label already contains it. This is the same lesson as TURN_SIG_MINE (0/20) and the colour studies: identification of a turn is cheap, the trade is not.
- V 2026-10-02 (R2X + CONF + echo + Zone-Retest) is not a validated composite here; R2X&CONF>0 is the only cell worth a forward look (n=133).
- Nothing built. Nothing changed in the app.
