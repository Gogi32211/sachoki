# OMC_SIGN_V1 — 15m O/M/C volume by the daily bar's sign and size (2026-10-13)

**Question (user).** "Let's analyse our OMC — volume behaviour on positive and negative bars." Spec sealed `bb23b2093eebe777`, k = 48 (24 cells × {r5/ATR, turn}), α = 0.05/48/2, VERIFY read once. Universe-wide, close ≥ $21, 2021-10..2026-10, **1,869,661 bars** (doji excluded, 5 forward bars required). Sign = close vs open; size = |close−open|/ATR tercile (cuts 0.24 / 0.54); DOM = the segment holding ≥ 45 % of O+M+C, else BAL. r5 = 5-bar close change / ATR, contrast vs the rest of the same (sign, size, ATR%, year) stratum; turn = piv3 lift vs the location stratum. Hypotheses H1 GREEN·C → r5>0, H2 RED·C → r5<0, H3 RED·O → r5>0 & turn>1, H4 GREEN-big·O → r5<0.

## Descriptive map — the profile does not depend on the bar at all
Mean shares O / M / C: GREEN big 0.160/0.272/0.568, mid 0.161/0.265/0.574, small 0.163/0.264/0.573; RED big 0.159/0.267/0.574, mid 0.162/0.263/0.575, small 0.164/0.263/0.573. DOM = C on **81 %** of all bars, BAL 11 %, M 5.6 %, O 2.2 % — identical across sign and size. The closing 15 minutes is the heaviest segment of every bar, green or red, big or small; "heavy close" is the default shape, not a condition.

## Return (r5/ATR): 0 / 24 — H1, H2, H3, H4 all fail
Every VERIFY contrast is within ±0.08 ATR with CIs crossing 0 (GREEN·C −0.00/−0.01/−0.02; RED·C −0.00/−0.03/+0.02; RED·O +0.03/+0.07/−0.01; GREEN-big·O +0.05). The strongest point, RED big M −0.08 [−0.23, +0.04], is not significant. Where the day's volume sits carries **no forward return**, on either colour of bar.

## Turn (piv3 lift, location held fixed): 18 / 24 PASS — symmetric and monotone in the OPEN share
| DOM | GREEN small/mid/big | RED small/mid/big |
|---|---|---|
| **O** | 1.16 · 1.22 · **1.38** | 1.17 · 1.23 · **1.45** [1.35, 1.55] |
| BAL | 1.10 · 1.12 · 1.18 | 1.09 · 1.15 · 1.23 |
| M | 1.06 · 1.08 · 1.09 | 1.11 · 1.12 · 1.20 |
| **C** | **0.93** · 0.94 · 0.96 | **0.94** · 0.98 · 1.02 |

The more the volume is front-loaded into the open, the more often the bar is a ±3-bar pivot — the same for green and red bars, and stronger for bigger bars; closing-dominant bars (the ordinary bar) turn slightly LESS often. This is not a sign effect: it is "an event bar (opening volume) is an extreme bar". The 🔄 TURN% V3 model already encodes this through its O-level state (🟦 ×1.45 is the same fact), so nothing here is new to the app.

## Verdict
- The O/M/C profile is **independent of the bar's direction and size**; the only thing that varies is HOW MUCH, not WHERE. Bar colour × volume placement carries **no return information** (0/24).
- Opening-heavy volume marks turn bars on both sides (×1.2–1.45), closing-heavy marks non-turn bars (×0.93) — a known and already-built identification fact (TURN%, 🟦), and the TURN family's lesson applies unchanged: identification without return.
- Nothing built.
