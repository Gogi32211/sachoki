# FLY_BD_V1 — the FLY-BD chip alone and on Edge fires (2026-10-24)

Spec sealed `252e93bdf116bf3b`, k = 2, CI level 97.5 %. Research only.
- **Chip** = fly_bd and not fly_abcd / fly_cd, exactly what the Superchart shows: a bearish Z bar, then a strong bullish T today, with the EMA reclaim.
- **Sample:** liquid bars, book exit against the ATR-matched control.

| test (registered > 0) | MINE | VERIFY (97.5 % CI) | 2024 / 2025 / 2026 | verdict |
|---|---|---|---|---|
| A FLY-BD chip on its own | **−0.82** | −0.25 [−1.05, +0.54] (n 4,846) | −0.96 / +1.08 / −1.09 | FAIL |
| B Edge fire with FLY-BD vs Edge fire with no FLY | −1.14 | +0.16 [−1.10, +1.39] | +1.07 / +0.04 / −1.02 | FAIL |

**Every FLY chip on its own** (book adj; all eligible bars average +0.08 in VERIFY):

| chip | MINE | VERIFY | n (VERIFY) |
|---|---|---|---|
| FLY (full ABCD) | −0.08 | +0.22 [−0.08, +0.51] | 312,918 |
| FLY-CD | −0.75 | −0.10 | 26,183 |
| **FLY-BD** | −0.82 | −0.25 | 4,846 |
| FLY-AD | +1.30 (n 30) | **+7.36 [+2.80, +11.76]** (n **51**) | 51 |

- **FLY-BD after 15 quiet bars:** −3.70 (n 88).
- **FLY-BD by price band (VERIFY):** $8-21 +1.28, $21-89 −0.26, $89+ **−1.51 [−2.52, −0.48]**.
- **With Edge families:** ZRT + FLY-BD +0.92 [−0.71, +2.54]; PAR + FLY-BD −1.27.

## Verdict
- **FLY-BD carries no edge**, alone or on an Edge fire. In MINE it was negative. The ZRT +1.12 seen in FLY_ZRT_V1 was noise.
- FLY-AD's +7.4 rests on 51 VERIFY bars. It is a curiosity, not a finding; it would need a forward read before anyone looks at it again.
- The only validated FLY use stays ✦ FLY-fresh (any FLY after ≥ 15 quiet bars).

Nothing built. Registry: `null_fly_bd`.
