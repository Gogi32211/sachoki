# WITHIN_SETUP_V1 — 🏅 RANK vs ⚖️ ev_n as the order inside one setup on one day (2026-10-24)

Spec sealed `9cd901447826e9fd`, k = 2, CI level 97.5 %. Research only.
- **Rows:** RANK_V1 walk-forward predictions (pred_A out of sample, each year fitted on earlier years).
- **Groups:** 886,621 fires in 34,266 (day, setup) groups with ≥ 4 fires.
- **Statistic:** mean adj of the fires above the group median minus those below it, averaged over groups.
- **Method:** book exit against the ATR-matched control.

| score | MINE 2022-23 | VERIFY 2024-26 (97.5 % CI) | 2024 / 2025 / 2026 | verdict |
|---|---|---|---|---|
| 🏅 RANK (pred_A) | −0.33 | +0.50 [+0.08, +0.92] | +0.47 / +0.86 / −0.04 | FAIL (MINE wrong sign) |
| **⚖️ ev_n** | +0.18 | **+0.87 [+0.38, +1.33]** | +1.01 / +0.66 / +0.98 | **PASS** |

**RANK − ev_n** on the same groups: VERIFY −0.43 [−0.93, +0.06], MINE **−0.59 [−1.17, −0.05]**.

**Both scores above the group median** (VERIFY): **+1.40** vs both below +0.11 (all fires +0.75).

**Per setup (VERIFY):**
- ev_n orders better in most families: Atomic +1.53, G3-gap +2.16, G3→L46 +1.81, Washout +1.30, Zone-Retest(-E) +1.21 / +1.81, RTB-Base +1.31.
- RANK orders better in the QZ-Capit family (+3.42 / +2.15 / +1.47), ZRT🟢 (+2.8 / +2.9) and HighBase (+1.85, where ev_n is −1.10).

## Verdict
- **⚖️ ev_n is the better within-setup order:** positive in every VERIFY year and non-negative in MINE.
- 🏅 RANK helps only in VERIFY and in a few families.
- **Caveat:** ev_n's CONF axis may be partly in-sample.

**Applied:** Brain-FULL's candidate list now orders fires of the same setup by ev_n (backend/brain/fullbook.py). STRICT is unchanged; changing its allocation order is a separate decision. Registry: `law_within_setup_ev_n`.
