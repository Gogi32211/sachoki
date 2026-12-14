# REVERSAL_ANATOMY_V1 — 0/3: the bars before a turn do not tell a real bottom from a failed one

Seal `99e39220a51dc2e5` (commit dff2d653) · liquid-500 · 556,825 bottom-zone bars 2004-26 · decision windows 2004-12 + 2013-21 ·
run once 2026-12-14 (354 s) after a noise rehearsal of the same script.

| test | statistic | MINE 2004-12 | VERIFY 2013-21 | pooled (95 % CI) | 2022-26 | verdict |
|---|---|---|---|---|---|---|
| **H1** the ladder identifies | lift, N ≥ 4 over N ≤ 1 | 0.968 | 0.961 | **0.965** (0.940 … 0.990) | 0.973 | **NULL — first-test STOP** (needed ≥ 1.10 in MINE) |
| **H2** the ladder pays | M top − bottom, pp | −0.10 | +0.07 | **−0.02** (−0.19 … +0.16) | +0.34 (−0.14 … +0.81) | **NULL — STOP** |
| **H3** all signals in one model | AUC(all) − AUC(geometry) | — | **+0.007** (−0.002 … +0.016) | — | +0.011 | **NULL** (needed ≥ +0.02) |

Base rates: a bottom-zone bar becomes a reversal (close +3 ATR within 20 bars before a close under the zone low) **16.5 %** of the
time (15.4 / 17.6 / 15.5 % by window). The zone as a whole: raw Book return +1.42 %, vs the market **+0.22** (MINE +0.17, VERIFY
+0.28, HOLDOUT +0.74) — a small mean-reversion premium of being at a 20-day closing low, before any signal.

## 1. The ladder of six pre-path signs (bars t−7 … t−1)
| N signs | share | reversal % (adjusted) | M vs market | win % |
|---|---|---|---|---|
| 0 | 13.5 % | 16.4 | +0.13 | 51.9 |
| 1 | 34.6 % | 16.6 | +0.32 | 52.0 |
| 2 | 23.1 % | 16.6 | +0.26 | 51.6 |
| 3 | 16.2 % | 16.4 | +0.16 | 51.3 |
| 4 | 8.9 % | 16.1 | +0.09 | 50.9 |
| 5 | 3.2 % | 15.8 | +0.00 | 50.8 |
| 6 | 0.4 % | 15.8 | +0.24 | 50.0 |

- More signs → not more reversals; slightly fewer (the CI of the lift excludes 1 on the low side). 5 of 18 years have lift > 1.
- Same ladder on ordinary days (placebo, 1.74 M rows): lift 0.978, money +0.03 → nothing bottom-specific either way.
- Without ax2 (N5 ≥ 3 vs 0): lift 0.959, money −0.06.
- Top rung vs the market on its own: +0.07 (block bound −0.30, 8/18 years).

Each sign alone (present vs absent, same day / location / candle):

| sign | true on | lift (95 % CI) | money (95 % CI) | 2022-26 lift / money |
|---|---|---|---|---|
| ax1 supply fades | 33.7 % | 0.981 (0.965 … 0.997) | −0.02 (−0.14 … +0.10) | 0.97 / +0.06 |
| ax2 demand appears (L34 / L43 / T9) | 67.4 % | 1.010 (0.991 … 1.031) | **+0.18 (+0.00 … +0.35)** | 0.98 / +0.60 |
| ax3 thrust shortens | 26.9 % | 0.983 (0.965 … 1.001) | +0.05 (−0.08 … +0.18) | 0.99 / +0.17 |
| ax4 range narrows | 20.0 % | 0.966 (0.945 … 0.985) | −0.15 (−0.29 … −0.01) | 0.99 / +0.11 |
| ax5 closes lift | 24.3 % | 0.998 (0.982 … 1.016) | −0.02 (−0.13 … +0.08) | 0.99 / −0.06 |
| ax6 RSI divergence | 11.6 % | 0.983 (0.956 … 1.009) | −0.04 (−0.27 … +0.18) | 0.99 / −0.03 |

Only ax2 keeps a small money effect (already seen today in FLOOR_REPEAT_RS_V1; not new evidence). None identifies.

## 2. Event-time atlas — the picture before the low is the same (212,116 low bars, j = 0; 28,223 real, 183,893 failed)
Share of bars of each kind, real ÷ failed. k ≤ 0 is knowable; k > 0 is hindsight.

| bar kind | k = −7 … −1 (range of the ratio) | k = 0 (the low bar) | k = +1 | k = +2 |
|---|---|---|---|---|
| demand bar (L34 / L43) | 0.97 … 1.08 | 0.95 | 1.27 (15.8 vs 12.5 %) | 0.57 |
| T9 | 0.93 … 1.05 | — | 1.89 (20.9 vs 11.0 %) | 0.08 |
| supply bar (red, vol↑, lower low) | 0.98 … 1.03 | 0.99 | 0.06 (1.4 vs 23.7 %) | 0.10 |
| quiet red | 0.97 … 1.03 | 1.02 | 0.26 | 0.68 |
| green bar | 0.96 … 1.03 | 0.99 | 1.94 (87.5 vs 45.2 %) | 1.51 |
| new 20-day closing low | 0.98 … 1.05 | 1.00 | 0.01 | 0.01 |
| wide bar (TR ≥ 1.5 ATR) | 0.95 … 1.04 | 0.98 | 1.55 | 1.07 |
| long lower wick | 0.95 … 1.00 | 0.93 | 0.78 | 0.96 |

Through the low bar itself every ratio is within ±8 % of 1. The two populations separate only on the bar AFTER the low — and
most of that is the label (a real bottom cannot make a lower close, so its next bar is green by construction).

## 3. The turn bar — descriptor classes and the user's marks (candle left out of the cell; vs all other zone bars)
| bar t | share | reversal % | lift (95 % CI) | money vs rest (95 % CI) | M vs market |
|---|---|---|---|---|---|
| green · vol↑ · new high | 10.3 % | 22.7 | **1.067 (1.035 … 1.099)** | −0.07 (−0.23 … +0.09) | −0.01 |
| green · vol↑ · no new high (= L34 / L43 class) | 7.1 % | 16.1 | 1.009 (0.983 … 1.036) | +0.15 (−0.03 … +0.34) | +0.37 |
| green · vol↓ · new high | 13.3 % | 20.9 | 0.996 | +0.06 | +0.30 |
| green · vol↓ · no new high | 11.4 % | 16.7 | 0.956 (0.937 … 0.974) | −0.06 | +0.17 |
| red · vol↑ · new low | 27.2 % | 13.3 | 1.015 | +0.02 | +0.28 |
| red · vol↑ · no new low | 3.9 % | 18.1 | 1.021 | **−0.28 (−0.51 … −0.07)** | −0.01 |
| red · vol↓ · new low | 15.9 % | 14.0 | 0.982 | +0.01 | +0.26 |
| red · vol↓ · no new low | 10.7 % | 15.9 | 0.968 (0.949 … 0.986) | +0.00 | +0.19 |

| mark on bar t | n | lift (95 % CI) | money vs rest (95 % CI) | M vs market | 2022-26 lift / money |
|---|---|---|---|---|---|
| T9·L34 | 7,886 | 1.043 (0.999 … 1.089) | +0.29 (−0.08 … +0.67) | +0.56 | 1.12 / +0.15 |
| L34 | 25,192 | 1.034 (1.004 … 1.063) | +0.14 (−0.03 … +0.34) | +0.30 | 1.04 / +0.03 |
| T9 | 27,876 | 1.007 (0.983 … 1.032) | +0.13 (−0.07 … +0.32) | +0.43 | 1.03 / +0.35 |
| L34 or L43 | 39,642 | 1.020 (0.996 … 1.043) | +0.13 (−0.03 … +0.28) | +0.30 | 1.03 / −0.02 |
| L43 | 14,450 | 0.993 (0.953 … 1.029) | +0.08 (−0.16 … +0.32) | +0.30 | 1.00 / −0.10 |
| T5·L43 | 9,725 | 0.998 (0.952 … 1.041) | +0.08 (−0.22 … +0.37) | +0.33 | 0.98 / −0.29 |
| T5 | 18,233 | 0.987 (0.955 … 1.020) | −0.05 (−0.29 … +0.19) | +0.17 | 0.97 / −0.20 |

- The class that best identifies a reversal (green, heavier volume, new high: +6.7 %) pays nothing — it is the bar that has
  already moved.
- The user's class (green, heavier volume, NO new high) does not identify (1.01) and has the best money of the eight (+0.15), with
  a CI that includes 0. T9·L34 is the best single mark (+0.29, CI −0.08 … +0.67); T5·L43's +0.33 vs the market is the zone's own
  +0.22 plus +0.08.
- Volume is the content: the quiet twin (green, vol↓, no new high) is the worst green class (lift 0.956, money −0.06).
- A red bar on heavier volume that does NOT make a new low looks like absorption and is the worst money (−0.28).

## 4. Bottom types
| type | share | reversal % | raw Book return | M vs market | win % | real bottoms the model catches |
|---|---|---|---|---|---|---|
| V (close fell ≥ 4 ATR in 5 bars) | 3.6 % | 11.9 | −0.40 | **−0.30** | 47.2 | 10.7 % |
| BASE (floor already there 5+ bars ago, within 1 ATR) | 53.6 % | 16.9 | +1.45 | +0.26 | 52.1 | 47.1 % |
| GRIND (the rest) | 42.8 % | 16.3 | +1.54 | +0.22 | 51.4 | 35.3 % |

Panic bottoms are the worst on every column in 2004-21 and the ones the model never flags. **Not a stable veto:** in 2022-26 the
V type has the same low reversal rate (12.0 %) but M +0.76 (BASE +0.66, GRIND +0.83) — the sign of the money flips. The ladder does nothing inside any type
(lift 0.81 / 0.97 / 0.95).

## 5. H3 — one model with everything (LightGBM, trained 2004-12, read on 2013-21)
| feature set | columns | AUC 2013-21 | AUC 2022-26 |
|---|---|---|---|
| geometry of bar t (location, candle, volatility, volume, momentum) | 22 | 0.587 | 0.574 |
| + context (RS, SPY regime, EMA position) | 27 | 0.594 | 0.580 |
| + six signs + 3,045 signal columns (1,730 marks, on t and in t−7 … t−1) | 3,079 | 0.594 | 0.585 |

- All signals over geometry: **+0.007** (−0.002 … +0.016). Context alone gives +0.0067; the 3,045 signal columns over context
  **+0.0006** (−0.009 … +0.009). In-sample the full model reaches 0.79 — it memorises, it does not learn.
- Gain: the six signs carry 0.3 %. The most used signal columns are RSI-2 low, 15-minute peak size, VA, PHYS E0, close / wick
  suffixes — descriptors of the candle, not independent information.
- Score deciles on 2013-21: reversal rate 10.8 % → 27.7 % with all signals, 11.2 % → 27.0 % with geometry alone. Top decile vs the
  market +0.38 (block bound −0.13) with all signals, +0.45 (bound +0.01) with geometry alone.
- No causality read was needed (no pass).

## 6. What is missing — the oracle (uses the future on purpose)
| what the classifier may see | AUC 2013-21 | AUC 2022-26 |
|---|---|---|
| all our signals | 0.594 | 0.585 |
| ONLY the market's next 20 days (one number per day) | **0.666** | 0.662 |
| geometry + the market's next 20 days | 0.694 | 0.681 |

| market's next 20 days, quintile | market return | reversal % | raw Book return | M vs market |
|---|---|---|---|---|
| 1 (worst) | −7.3 % | 8.3 | −5.08 | +0.32 |
| 2 | −0.8 % | 11.2 | −0.56 | +0.03 |
| 3 | +1.4 % | 16.2 | +1.88 | +0.48 |
| 4 | +3.5 % | 19.2 | +4.03 | +0.43 |
| 5 (best) | +8.6 % | **33.1** | +10.09 | +0.16 |

Share of the real-or-failed variance (2013-21): the day (all zone bars of the same date) **17.5 %** (≈ 1 % of it is the
in-sample baseline measured on noise) · all our signals **1.1 %** · geometry 0.9 % · the rest, about 80 %, is specific to the
stock and is in no bar we have.

**Reading.** Whether a bottom zone turns is decided roughly fifteen times more by what the market does next than by everything we
can read on the stock's bars. The stock's excess over the market does not depend on the market's path (M is flat across the
quintiles), so a correct market call changes the raw result (−5 % … +10 %), not the edge.

## Verdict in one paragraph
The six "trend is changing" signs of the seven bars before a turn do not separate real reversals from failed ones (lift 0.965),
do not pay (−0.02), and the picture before the low is statistically the same in both groups. Every signal we own, in one model,
adds +0.007 AUC to the plain geometry of the bar. The signals are sufficient to SEE a bottom zone and insufficient to tell which
zone will hold; what is missing is not on the bar: (1) the market's own next weeks, (2) the stock-specific reason (about 80 % of
the variance, unexplained), (3) for panic bottoms, nothing we have works. What is worth keeping: V-type zones turn least often in every era (their money sign is not stable); the
class "green, heavier volume, no new high" as the least-late turn bar (small, unconfirmed money); T9·L34 as its best member.

## Honesty notes
- Pre-seal review by an independent agent found one blocking defect and it was fixed before sealing (SPEC.md §Pre-seal checklist):
  ax4 had been corrupted by a frame-long float cumulative sum (false 51.8 % → true 20.5 %).
- `test_dry.out` is the rehearsal on seeded noise outcomes (lift 0.994, money −0.01, AUC 0.50, placebo 0.997): the script creates
  no effect by itself. Two-way fits converged (≤ 66 sweeps, max day mean < 1e-9).
- The `final` block was added to RESULT.json after the run for the ledger (same verdict strings the run printed); test.py now
  writes it.
- ax2 was already exposed today; everything in §3 is descriptive (15 rows, no multiplicity control) — the +0.15 / +0.29 are
  candidates, not findings. 2022-26 is in-sample for most lake marks.
- The label is strict (+3 ATR before any close under the zone low); a looser label would raise the base rate, not create a
  separation that the atlas does not show.
- **Scope of "all signals" (user's question 2026-12-14, checked).** H3 used the lake atoms with 20-year history only. NOT in the
  model: the Superchart rows TZ 4H / TZ 1H (intraday T/Z codes with ↑ ↓ arrows; app store from 2025-06, research
  `tz_arrows_intra` 2004-26), TZ W / TZ M (store from 2018), the daily ↑ ↓ arrows themselves (store from 2021; they are a
  score of lake atoms that WERE in the model), prod-only atoms (EDGEP, ⚖️, 🧩LS, 🏅, CONF20), and the FURIE rows. Lower-timeframe
  information that WAS in: 1H / 4H reversal today (△ ▲), MTF echo, turn echo, 🔄1H / 🔄30m, 💥15m / 30m / 1H, 🎨15m, ▽△ anatomy
  (1H shape + 15m absorption) — together about 5 % of the model's gain. So the H3 sentence reads "every 20-year daily-lake
  signal", and whether 4H / 1H arrows around a daily bottom zone separate real from failed lows is NOT answered here.
  **Closed the same day:** the rows were added to the lake and tested in `research_out/reversal_anatomy_ltf_v1` — 0/2 NULL (↑ arrow on
  4H / 1H: lift 0.986; the 158 TZ columns: Δ AUC +0.0016).
- No live rule changed.
