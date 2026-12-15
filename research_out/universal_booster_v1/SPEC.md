# UNIVERSAL_BOOSTER_V1 — spec (human version of spec.json)

**Question.** The user (2026-12-15) asked this: a few conditions (RS, 🕐DR, Coil-Floor) seem to improve many setups. Does a context condition B, on the bar of an Edge fire, improve the fires of most different setups? Fires are compared within the same setup, on the same day, at matched ATR and price.
**H9 (the user's fractal "a" coefficient).** Do the boosters help more on rough paths (low Hurst) than on smooth ones?

**Data.**
- The edge_booster_v1 fires and pairs, unchanged: 683k fires, 140 setups, liquid-500, 2004-26.
- Boosters and character come from features.py. It uses no outcome and nothing after the close of t.

**Data contract.** PASS with warnings:
- atrp is fine: no fire sits on a warm-up bar.
- B8 is unknown during the SPY warm-up; those fires leave the B8 read.

**Boosters.**

| Code | Condition |
|---|---|
| B1 | Two-level RS |
| B2 | Within 15 % of the 52-week high |
| B3 | EMA200 rising |
| B4 | Held base |
| B5 | 30m dual reclaim (15m is not in the lake) |
| B6 | 💥15m volume peak ≥ 4 |
| B7 | Close in the top third of the bar |
| B8 | SPY > EMA200 ∧ breadth > 50 % (day-constant, so grouped by (setup, quarter)) |

**Positive controls (no verdict).**
- C1: RS age ≥ 21
- C2: 1H 🕐DR

**Character, measured on the fire bar.**
- Hurst, ATR%, AC20, tail.
- Step 0 persistence, measured without the outcome: only ATR% is a trait (ρ 0.83). Hurst (0.10) and AC (0.09) are phases.

**Test.**
- The residual is M minus its (setup, day) group and its year × ATR q × band × window cell.
- For each setup: Δ = on − off.
- MINE first test: share of setups with Δ > 0 must be ≥ 60 %, and median Δ ≥ +0.25. Otherwise STOP.

**SUPPORTED requires all of these on VERIFY (2013-21H1):**
- median ≥ +0.19
- share ≥ 60 %
- block bound > 0
- above the placebo p95 (200 draws)

**H9.**
- The statistic is the mean over B1-B8 of [Δ in the low-H tercile − Δ in the high-H tercile].
- MINE must be > 0, otherwise STOP.
- SUPPORTED requires VERIFY ≥ +0.19 and block bound > 0.

**Multiple testing.** k = 9, α = 0.0056.

**Windows.**
- HOLDOUT is descriptive.
- The rest is descriptive too: the map by character terciles, plain % at 1/5/10/20 days, correlations, and years.

**Known limits.**
- B4 is loose (on 70 %).
- Some setups contain RS or DR in their own definition; those have no contrast.
- The MINE gate has low power.
- One rehearsal slip: the control C1's real plain % was printed once before sealing.
