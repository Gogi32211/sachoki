# BASE_MANIP_V1 — springs, upthrusts and the entry inside a coil/cluster base (2026-10-15)

**Question (user, from AMD Feb–Apr 2026).** A base starts with 🧊CF, more bottom signals follow, then several fake breakouts up and down, then the real breakout. Can we detect the "manipulation" and enter after it — or build a small position on CF with a stop and add after the manipulation? Spec sealed `7770cb6d06e809b1`, k = 5, VERIFY 2024..2026-09-10 read once.

**Design.** Episodes anchored by a 🧊Coil-Floor fire (CF, 15,821) or a 🎯Confluence≥3 fire (C3, 31,742), $21+. Base = min low / max high of t0−25..t0. Episode ends at BREAKOUT (close > ceiling + 0.5 ATR), BREAKDOWN (close < floor − 1 ATR, no close ≥ floor in 3 bars) or 60 bars. SPRING = low < floor with a close ≥ floor on the bar or within 3; UPTHRUST = high > ceiling, close ≤ ceiling. Paired entries on the same episode, all with the book exit (15 % stop, 12·ATR trail, 60 bars): A anchor, B first spring recovery, C first upthrust, D breakout; strategies HALF (½A + ½B) and STOP_REENTER (A with a floor − 1 ATR stop, re-enter at B). VERIFY episodes: CF 7,124 · C3 16,874 · all 23,998. Outcomes: BREAKOUT 34 %, BREAKDOWN 47 %, timeout 19 %.

## Results (VERIFY, episode-level CI clustered by anchor date, α 0.05/10)
| | CF | C3 | ALL |
|---|---|---|---|
| **Q1 P(BO) by springs 0 / 1 / 2+** | 0.43 / 0.42 / **0.26** (2+ vs 0: ×0.60 [0.49, 0.75]) | 0.51 / 0.29 / **0.22** (×0.42 [0.37, 0.47]) | 0.50 / 0.33 / 0.23 (×0.46) — 3/3 years |
| **Q1 P(BO) by upthrusts 0 / 1 / 2+** | 0.21 / 0.67 / 0.70 (×3.3 [2.9, 3.9]) | 0.21 / 0.72 / 0.72 (×3.5) | 0.21 / 0.71 / 0.71 (×3.4) — 3/3 years |
| **Q2 B spring − A anchor** | −0.39 [−1.62, +0.46] (A +3.61, B +3.22) | **+2.71 [+1.87, +3.73]** (A +0.78, B +3.49), 3/3 yrs | +1.67 [+0.67, +2.62] |
| Q2 C upthrust − A | −12.9 (C +1.47 vs A +14.37) | −10.6 (C +3.00 vs A +13.62) | −11.3 |
| Q2 D breakout − A | −19.3 (D +1.45 vs A +20.77) | −16.4 (D +2.25 vs A +18.67) | −17.3 |
| **Q3 HALF − FULL A** | **−0.98 [−1.48, −0.50]** | −0.85 [−1.58, −0.17] | −0.89 |
| **Q3 STOP_REENTER − FULL A** | **−0.82 [−1.40, −0.28]**, stopped 63 % | −0.35 [−0.67, +0.05], stopped 50 % | −0.49 [−0.85, −0.16], 53 % |
| Q5 P(BO) by ⚖️ at the first spring (2-3 / 4+) | 0.23 / 0.29 | 0.18 / 0.25 | 0.19 / 0.27 |
| Q4 timing | first spring at bar 1, 3.3 springs/episode, BO at bar 24 | bar 4, 2.6 springs, BO at bar 23 | |

## Reading
1. **"More manipulation → breakout" is backwards.** Every spring is a floor break; two or more of them cut P(breakout) roughly in half (×0.46, every year, both anchors, MINE agrees: 0.43 → 0.20). Springs are the norm (2.6–3.3 per base, the first one on bar 1–4), and a base that keeps breaking its floor is weakening, not loading. Part of this is exposure (a fast breakout leaves no time for springs), but the MINE/VERIFY agreement and the C3 0-spring rate of 0.51 say the direction is real.
2. **Upthrusts "predict" the breakout only because they are near-breakouts:** an upthrust means price already touched the ceiling; P(BO | reached the ceiling) 0.7 vs 0.21 is location, not manipulation. No information to act on before it happens.
3. **The spring entry is the Spring edge, confirmed inside the base:** after a 🎯≥3 cluster, buying the first spring recovery beats buying the cluster bar by **+2.7 pp** (3/3 years); after 🧊CF it is equal (the CF bar already is the floor). Spring-recovery is a legitimate ADD / late-entry point.
4. **Scaling with a floor stop costs money.** A stop at floor − 1 ATR is hit in **50–63 %** of episodes — the base's own springs trigger it — and re-entering after the spring recovers most but not all: −0.5…−0.8 pp vs simply holding the full anchor position with the trail. HALF-sizing costs the same (−0.9). The position-building idea fails because the stop sits inside the base's noise.
5. **Entering at the upthrust return or the breakout captures +1.5…+3 % where the anchor captured +14…+19 %** on the same episodes; the breakout entry's raw +2 % is the old breakout-null result from a new angle.

## Verdict
The base is bought at the floor (🧊CF / cluster) full-size with the trail, or at the first spring recovery; it is not scaled with a floor stop, and the count of fake-outs is not a signal — fewer floor breaks is better. Nothing built; nothing changes in the app (the Spring edge and the trail are already there).
