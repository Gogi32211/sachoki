# ACC_STATE_V1 — the base's accumulation STATE at an S&P 500 new low (2026-10-12)

**Question (user).** "Let's analyse accumulation anyway." New angle after BOTTOM_FINGERPRINT_V1 / PIVOT_POINTS_V1 (bottom = candle + coil/base context): measure the base itself, as Wyckoff accumulation descriptors known at t, and ask whether its state marks the new-low bars that become confirmed bottoms. ACC_EPISODE_V1 (the user's zone schema, episode outcomes) was 0/6 and is not repeated.

**Design.** Spec sealed `ae9d1b862f3fcb80`, k = 32, α = 0.05/32/2, VERIFY read once. Base = BOTTOM_FINGERPRINT_V1 AMENDMENT_1 frame (S&P 500, close ≥ $21, new 10-day low, 109,284 bars; MINE 52,071 / VERIFY 57,213), label y2 (low holds 5 bars AND close ≥ close+2·ATR in 20), strata pos20 quintile × ATR% tercile × (close−low)/ATR quartile × year.
Descriptors (all from bars ≤ t, quartiles by MINE cuts): **age** bars since the 60-bar high (cuts 14/32/51) · **width** 25-bar range/ATR (4.2/5.1/6.2) · **depth** (60-bar floor − low[t])/ATR (−3.2/−0.9/+0.2) · **tests** new-10d-low bars in the prior 60 (7/11/14) · **voldry** vol20/vol60-prior (0.82/0.95/1.12) · **ad20** Chaikin A/D 20-bar change / vol20 (−2.9/−1.0/+1.0) · **rs20** close/SPY 20-bar change (−7.3 %/−2.9 %/+1.2 %). Composites pre-registered: WYCKOFF = spring-depth (0..0.5 ATR) & dry volume & A/D↑; WYCKOFF_RS = + RS↑; ANTI = deep (>1.5 ATR) & volume↑ & A/D↓; COIL_SPRING = narrow & spring-depth.
Prediction (sealed): depth and width carry it; voldry and ad20 null.

## Result: 0 PASS / 0 ANTI of 32
| ladder (Q1→Q4 lift) | MINE | VERIFY |
|---|---|---|
| age | 0.89 1.00 1.06 1.06 (span +0.17) | 0.99 0.99 0.99 1.05 (+0.06) |
| width | 0.95 1.00 1.01 1.04 (+0.09) | 0.99 1.00 1.00 1.01 (+0.02) |
| depth | 0.93 0.94 1.06 1.06 (+0.13) | 1.00 0.98 0.99 1.03 (+0.02) |
| tests | 0.92 0.94 1.00 1.12 (+0.21) | 0.95 1.02 0.99 1.05 (+0.10) |
| voldry | 0.87 0.96 1.08 1.10 (+0.23) | 1.04 1.03 0.98 0.96 (**−0.08, flipped**) |
| ad20 | 1.03 1.03 0.99 0.94 (−0.10) | 1.03 1.01 0.97 0.99 (−0.04) |
| rs20 | 0.97 1.00 1.01 1.02 (+0.06) | 1.02 0.99 0.98 1.01 (−0.02) |

Composites (VERIFY): **WYCKOFF ×0.90** [0.65, 1.14] n=631 (2026 ×0.62) · WYCKOFF_RS ×1.14 [0.42, 1.87] n=79 · ANTI ×0.86 [0.45, 1.36] n=234 · COIL_SPRING ×0.98 [0.81, 1.15] n=1,955. Every quartile cell sits in 0.95–1.05 with 11k–18k fires: precise nulls. The MINE ladders that looked monotone (voldry +0.23, tests +0.21, age +0.17) are flat or reversed out of sample — the MINE→VERIFY level gap again.

**One side note, not a result:** the xbook column (descriptive) differs by A/D slope — ad20 Q1 (A/D falling hardest) −1.03 pp [−1.85, −0.37], Q4 (A/D rising) +0.95 pp [+0.22, +1.66] at α/32 — a ~2 pp return spread with no bottom-rate difference. If it is worth anything it is a RETURN question for a fresh sealed study, not a bottom-identification finding.

## Verdict
- **The state of the base does not mark the bottom.** Age, width, depth of undercut (spring vs collapse), number of floor tests, volume drying up, the A/D slope, relative strength — none separates the new-low bars that hold from those that keep falling once location and the candle are fixed. The pre-registered Wyckoff composite is, if anything, slightly negative.
- The prediction (depth, width) failed; the prediction that volume and A/D are null held.
- Three studies on the same 109k bars now agree: at a new 10-day low, what separates a bottom from continuation is the reversal candle itself (and 🧊coil_floor, already built). Signals, levels and accumulation descriptors add nothing on top. Nothing built.
