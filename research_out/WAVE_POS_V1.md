# WAVE_POS_V1 — first pullback vs later pullbacks: order carries nothing, trough depth carries a little (2026-10-17)

**Question (user: "sainteresoa 1 tu 3-s shemdegi pullback-ia").** After Elliott was closed, is the pullback after the FIRST up-swing off a low (the wave-2 analogue) better than the second (wave-4) or later ones? Spec sealed `c99baa21e9e212b7`, k = 6, VERIFY 2024-01-01..2026-07-20 read once.

**Design.** ZigZag 3 × ATR pivots (ELLIOTT_MECH mechanics), entry = a CONFIRMED low pivot that is a higher low after a higher high (an uptrend pullback that has ended, stamped at confirmation). Order n = consecutive completed HH→HL cycles ending at that low: n=1 59.5 %, n=2 24.1 %, n≥3 16.4 % of 32,513 HL pullbacks. Secondary axis: deep trough = the sequence's starting low was a 60-bar low (44 %). Contrast = cell − pooled HL control, stratified by date × band × ATR% quintile; ladder test n=1 > n=2 > n≥3; book exit; day-clustered CI at α 0.05/6.

## Results (VERIFY)
| band | n=1 raw / Δ | n=2 raw / Δ | n≥3 raw / Δ | ladder n=1 − n≥3 [CI] | monotone |
|---|---|---|---|---|---|
| $21-89 (9,340) | +1.08 / −0.07 [−0.48, +0.36] | +0.16 / −0.40 [−1.14, +0.25] | **+1.47 / +0.75** [−0.11, +1.60] | **−0.82** [−1.91, +0.28] | ✗ (3+ best) |
| $8-21 (6,031) | +1.29 / +0.24 [−0.53, +1.15] | +1.40 / −0.06 | −0.52 / −0.82 [−2.55, +0.70] | +1.06 [−0.87, +3.36] | ✓ but CI crosses 0 |

MINE: $21-89 monotone (+0.13 / −0.25 / −0.26) — the opposite ordering from VERIFY; $8-21 not monotone. Year cells flip sign inside every band.

**Deep-trough axis (raw mean / median, VERIFY):**
| | n=1 | n=2 | n≥3 |
|---|---|---|---|
| $21-89 deep | +1.60 / −0.59 | +0.68 / −1.62 | **+2.15 / +0.12** |
| $21-89 shallow | +0.65 / −2.20 | −0.27 / −3.91 | +0.93 / −3.61 |
| $8-21 deep | +1.01 / −8.02 | +0.47 / −6.93 | −1.44 / −8.81 |
| $8-21 shallow | +1.48 / −5.90 | +2.02 / −5.29 | +0.04 / −4.66 |

**Population context:** the whole "confirmed HL pullback" population earns +0.92 / median −1.81 / win 45 % in $21-89 — *below* the random-phase control (+1.70 / −1.10 / 46.5 %). A pullback that has already turned 3 ATR up is a bounce being chased, not a pullback being bought; this is the ELLIOTT_MECH context line (confirmed lows +0.93 vs confirmed highs +1.20) again.

## Reading
1. **Order is not a signal.** Not monotone in the quality band (n≥3 is the best cell there), monotone-but-empty in the lottery band, MINE and VERIFY disagree on the direction — noise around zero.
2. **Depth beats order.** In $21-89 a sequence that started from a 60-bar low beats a shallow one in every order cell (+1.0…+1.2 pp raw, medians −0.6 vs −2.2); in $8-21 it reverses for n≥3. This is the capitulation-origin effect the book already holds (Capit-Bounce, 🎯Cluster, Washout) — the *trough*, not the count after it.
3. **The entry definition matters more than either axis:** buying a confirmed higher low (after the 3-ATR turn) under-performs a random bar. The book's pullback law (PULLBACK universal winner) is about buying INSIDE the dip — close ≤ EMA20 in an uptrend, 15m-RSI ≤ 28 (High-Base), the spring recovery — not after the swing has confirmed.

## Verdict
NULL on the registered ladder (0/6). "Wave 2 vs wave 4" is not a distinction the market pays for; what pays is where the trend started (deep trough) and buying before the turn confirms. Nothing built. Artifacts: `wave_pos_v1/{spec.json, run.py, out.txt, pullbacks.parquet}`.
