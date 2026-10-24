# FLY_HB15_V1 — does a FLY on the same bar add to HB15? (2026-10-24)

Spec sealed `e380519dc9fdfc61`, k = 2, CI level 97.5 %. Same code as FLY_ZRT_V1, with HB15 in place of ZRT.
- **Second look at VERIFY:** the VERIFY number for HB15 was already printed descriptively in FLY_ZRT_V1 (−0.63). MINE is fresh.
- **Sample:** 29,542 HB15 fire-days. FLY sits on 12.9 % of them, against 25 % of all bars.

| test (registered > 0) | MINE | VERIFY (97.5 % CI) | 2024 / 2025 / 2026 | verdict |
|---|---|---|---|---|
| A HB15 with FLY vs without | −0.49 | −0.63 [−2.22, +0.88] | −0.44 / −1.73 / +0.40 | FAIL (null, leaning negative) |
| B HB15 with a fresh FLY vs not | −0.63 (n 30) | −0.86 (n 55) | — | FAIL (too few) |

**HB15 by FLY type (VERIFY adj):**

| no FLY | FLY | FLY-CD (n 188) | FLY-BD (n 24) |
|---|---|---|---|
| **+1.21** | +0.64 | −0.75 | +5.5 |

**By price band, FLY vs no FLY (VERIFY):** $8-21 **−3.31 [−6.15, −0.32]**; $21-89 −0.05; $89+ −0.43.

## Verdict
HB15 is better **without** a FLY (+1.21 vs +0.64), and FLY on cheap HB15 names ($8-21) is clearly worse. FLY adds nothing to HB15, as with ZRT. Registry: `null_fly_hb15`. Nothing built.
