# FLAT6_REVALIDATION_V1 — six large families under the book's own engine, 2024-26 (2026-10-14)

**Question.** BOOK_AUDIT_V2 (uniform simulator, same-day × ATR-bin mean of all liquid bars as baseline) found Zone-Retest, Washout, RTB-Base, P55, QZ-Capit-Rev and Parabola ≈ 0 on 2024-26. Are they flat under the book's engine and gates? Spec sealed `75a1a5866118763a`; `edge_replay._frame(60, 3M)` + `_pathsim(trail, stop 10 %, atr_k 12, 60 bars)`, trades split by date_in; the book's every-10th-bar ATR control (phase-fixed), day × ATR-quintile cells. k = 6, α = 0.05/12. First pass computed mean(trade − control MEDIAN) — a skew-inflated hybrid; it was replaced before any conclusion by two consistent statistics, both reported.

## Result (VERIFY 2024-26, book engine)
| family | n | raw mean / median / win / PF | control mean / median | **edge mean-vs-mean [CI]** | **book day-median edge** (day-win) |
|---|---|---|---|---|---|
| Zone-Retest | 79,480 | +2.77 / +0.60 / 52.0 / 1.46 | +2.09 / +0.98 | **+0.68 [+0.31, +1.12]** ✓ | −0.30 (45.6 %) |
| Washout | 16,303 | +4.35 / +1.44 / 53.5 / 1.68 | +3.82 / +1.97 | +0.52 [−0.29, +1.30] | −0.34 (47.5 %) |
| RTB-Base | 23,584 | +2.37 / +0.30 / 51.0 / 1.40 | +2.51 / +1.46 | **−0.15** [−0.63, +0.37] | **−0.74 (40.5 %)** |
| P55 | 18,730 | +2.57 / +0.42 / 51.1 / 1.37 | +1.76 / +0.50 | **+0.82 [+0.17, +1.39]** ✓ | −0.37 (47.8 %) |
| QZ-Capit-Rev | 21,179 | +3.13 / +0.96 / 52.6 / 1.52 | +2.60 / +1.31 | +0.53 [−0.10, +1.13] | +0.11 (50.9 %) |
| Parabola | 64,561 | +1.97 / +0.38 / 51.2 / 1.32 | +1.05 / +0.12 | **+0.93 [+0.56, +1.32]** ✓ | +0.03 (50.7 %) |

Context 2021-23 (same engine): mean-vs-mean edges +1.6 / +1.7 / +1.1 / +1.0 / +1.6 / +0.3; day-median edges +0.8 / +1.1 / +0.7 / +0.0 / +0.5 / −0.4, day-win 50–60 %. Raw means were lower then (controls were −0.4…−2.6 in the bear years) — the families' *relative* edge was larger when the market was worse.

## Reading
- **The raw book numbers are real and the audit's zeros are real — they measure different things.** Raw +2–4 % in 2024-26 is what any liquid bar's 60-bar trail returned in a bull window (controls +1.1…+3.8). Against a same-day × ATR control the families keep **+0.5…+0.9 pp of mean** (three of six significant at Bonferroni) and **≈ 0 of median**: the remaining edge is a thin right tail on the average trade, not a better typical trade. In 2021-23 both the mean and the median edge were positive. This is edge decay in its exact form.
- The Replay tab's headline (mean/median/win/PF/years) does not subtract a control; its `day_med_edge_atr` field does, and on 2024-26 that field is ≤ 0 for five of six. Readers of the book should look at that field, not the raw mean, for "is it better than nothing".
- Per the sealed rule (ATR-matched mean CI > 0): **Zone-Retest, P55, Parabola stand** (thin-tail note); **RTB-Base fails** (−0.15 mean, −0.74 day-median, 40 % day-win) → proposed 🟡 WATCH; **Washout and QZ-Capit-Rev** cross zero → proposed 🟡 WATCH-candidate, to be re-read with 2026 H2 before any demotion.
- No display or tier changes were made; the user decides.
