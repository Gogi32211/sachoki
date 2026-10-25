# CHIP_CENSUS_V1 — 38 NEUTRAL, 1 VETO candidate (wyc_phase = ACC_TR onset), 0 buy candidates

| | |
|---|---|
| Question | Does any β / rtb / Cat / 523 / WYCK chip, taken as an event (onset), pay or hurt under the book exit vs the ATR-matched control? |
| Test | Seal `6b40da66c2da97b0`. 39 chips, 2021-10 → 2026-07. k = 39 Bonferroni, one-sided per direction, 5,000 day-clustered draws. Look-ahead handled: swing HL/LL/HH/LH placed on the confirmation bar t+3; the Wyckoff-v2 stages are already stamped on their confirmation bar. |
| Buy candidates | **none**. The closest: wt_lps +0.56 [+0.06, +1.03] (< +1 pp), wt_spring +0.89 (CI crosses 0), swing HH@t+3 +0.57 (MINE −0.36). |
| Veto candidates | **wyc_phase = ACC_TR (first bar of a Wyckoff accumulation trading range)**: VERIFY −4.36 [−7.11, −1.26] n 979, MINE −2.85, years −2.8 / −3.7 / −7.8. |

## ACC_TR, checked

- **Not pinned stocks:** 1 % of the events are pinned.
- **High volatility:** median ATR 8.1 % vs 3.2 % for the liquid universe.
- **69 % stop out at −15 %;** the median raw book return is −15.15 %.
- **Price bands, VERIFY:** $8-21 −4.7 · $21-89 −2.4 · $89+ −8.2.
- **Inside Edge fires, same day (VERIFY):** −3.43 [−7.94, +0.88], n 139. Rare in the Brain's candidate set.

**Reading.** The engine calls a volatile post-decline range "accumulation", but on average it is not over: the next leg down is more common than the markup. It goes to a forward seal (ACCTR_FWD_V1).

## Other notable (NEUTRAL)

- prebreak_prime: −8.46 (n 50, too few).
- wyc DIST_TR −3.15, SPRING −2.37 and SOS −1.67: intervals cross 0.
- MKDN: −0.91, every year negative, but under −1 pp.
- β, rtb, Cat, AD-FRESH / AD-CLU and the PreBreak tiers sit around 0 (−0.3 … +0.4).
