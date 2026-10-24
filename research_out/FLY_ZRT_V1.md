# FLY_ZRT_V1 — does a FLY on the same bar add to a ZRT fire? (2026-10-24)

Spec sealed `a6008de387ddaf52`, k = 2, CI level 97.5 %. Research only.
- **Sample:** 231,904 ZRT fire-days on liquid names.
- **Method:** book exit against the ATR-matched control.
- **FLY** means any of fly_abcd / cd / bd / ad on the bar.
- **How often FLY appears:** on **25 %** of all eligible bars and on **43 %** of ZRT fires, so seeing both chips together is ordinary.

| test (registered > 0) | MINE | VERIFY (97.5 % CI) | 2024 / 2025 / 2026 | verdict |
|---|---|---|---|---|
| A ZRT with FLY vs without | −0.05 | −0.21 [−0.65, +0.22] | −0.13 / −0.37 / +0.01 | FAIL (null) |
| B ZRT with a *fresh* FLY (first in 15 bars) vs not | −0.65 | **−0.98 [−1.93, −0.07]** | −0.21 / −1.67 / −1.24 | FAIL, the other way |

**ZRT by FLY type (VERIFY, adj):**

| none | FLY | FLY-CD | FLY-BD (n 677) |
|---|---|---|---|
| +0.21 | −0.01 | −0.02 | +1.12 |

Price bands all ≈ 0.

**Other families with FLY vs without** (VERIFY, descriptive; about 15 contrasts, so one or two significant ones are expected by chance):
- G3² **+1.82 [+0.35, +3.25]**;
- 🕐DR **−0.99 [−1.80, −0.08]**;
- everything else spans 0.

## Verdict
- **FLY on a ZRT bar is not a confirmation.** It is the same trade, and a fresh FLY is if anything slightly worse.
- This is one more case of the layer-independence law (CROSS_STAR, the co-occurrence map): two chips on one bar ≠ a stronger signal.
- Nothing built. Registry: `null_fly_zrt_concurrence`.
