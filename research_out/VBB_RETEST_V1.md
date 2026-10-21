# VBB_RETEST_V1 — volume-peak body zones: breakout/breakdown retests carry no edge, the short side loses (2026-10-21)

**Question (user).** The Pine 261021_VBB_RETEST (v9) marks VB/B volume-peak bars' BODY zones and the retests: BREAKOUT → retest from above → hold (▲ BO·retest), BREAKDOWN → retest from below → reject (▼ BD·retest), plus plain hold / reject. Does BO·retest pay long, does BD·retest pay short or at least veto a long? Spec sealed `0b767f6b28f88a98`, k = 8, VERIFY 2024-01-01..2026-07-20 read once. Python port of the Pine defaults (VB ∪ B bars that are 20-bar volume highs, body zone, life 90, supersede 5, side = last outside close, 0.5 % touch, colour not required, first mark per 2-bar episode).

**Density.** 733k events on 5.5M bars = **13.3 % of all bars** (BO 232k · HOLD 126k · BD 244k · REJECT 131k); about half of the zones come from B (not VB) bars. Control = random-phase every-40th bar, matched by date × band × ATR% quintile; book exit for the long return; fwd20 unmanaged; BD·retest also simulated as a short (stop top + 0.5 ATR, 12·ATR trail).

## Results (VERIFY, Δ = event − matched control, pp, CI at α 0.05/8)
| band | event | N | long raw mean / med / win | **Δ long [CI]** | years 24/25/26 | fwd20 Δ | short-sim |
|---|---|---|---|---|---|---|---|
| $21-89 | ▲ BO·retest | 42,292 | +2.04 / −0.26 / 49.1 % | **+0.32 [−0.19, +0.85]** | +0.05 / +0.29 / +0.77 | +0.15 | |
| | ▲ hold | 22,344 | +1.48 / −0.93 / 46.8 % | −0.10 [−0.71, +0.50] | −0.42 / +0.17 / −0.03 | +0.19 | |
| | ▼ BD·retest | 40,496 | +1.71 / −0.30 / 48.9 % | **+0.02 [−0.49, +0.49]** | +0.29 / −0.19 / −0.05 | **+0.06** | **mean −1.27 %, win 19 %** |
| | ▼ reject | 19,470 | +1.50 / −1.24 / 46.6 % | +0.33 [−0.33, +1.08] | +0.09 / −0.21 / +1.64 | −0.04 | |
| $8-21 | ▲ BO·retest | 27,263 | +1.05 / −4.07 / 42.2 % | −0.07 [−0.92, +0.64] | −0.04 / −0.39 / +0.34 | −0.03 | |
| | ▼ BD·retest | 27,978 | +1.16 / −5.36 / 41.0 % | −0.01 [−0.76, +0.74] | −0.48 / +0.11 / +0.58 | +0.15 | mean −1.21 %, win 23 % |
| $89+ (descr.) | ▼ BD·retest | 21,578 | +1.31 / −0.79 / 48.3 % | +0.52 [−0.13, +1.11] | all + | −0.19 | mean −1.29 %, win 19 % |

Sibling contrasts (matched): BO·retest − hold +0.43 [−0.10, +0.94] ($21-89), −0.76 [−1.86, +0.13] ($8-21); BD·retest − reject −0.20 / −0.13 / +0.82 [+0.12, +1.55] ($89+ — the breakdown retest is *better* for a long than a plain reject there). MINE agrees: every Δ within ±0.4 pp, CIs through zero.

## Reading
1. **0 / 8.** No cell clears the gate; the largest point estimate (BO·retest $21-89, +0.32) is a third of the Zone-Retest edge and not stable by year.
2. **The breakdown retest is not bearish.** After ▼ BD·retest the next 20 days are *up* +1.0 % (control +0.8 %), the long return equals the control (Δ +0.02), and a mechanical short of it **loses −1.2…−1.3 % per trade with a 19–23 % win rate** in every band and both windows. As a long veto it has nothing to subtract. This is the ZRT UP-mirror result and the book's short-side closure, reproduced on the user's own zone definition.
3. **Why the chart looks convincing:** at 13 % of bars there is a mark near every swing; the eye keeps the ones that worked. The zone itself (a volume peak's body) is a fine *descriptive* level — the retest grammar on top of it is noise.
4. The $89+ anomaly (BD·retest better than reject for a long) is the price-zone law again: large caps bounce off breakdowns more than they follow through.

## Verdict
NULL, both sides; short side negative. Nothing built; the Pine stays a visualisation (zones = levels), and the ▼ BD·retest label must not be read as a short entry. Artifacts: `vbb_retest_v1/{spec.json, run.py, out.txt, events.parquet}`.
