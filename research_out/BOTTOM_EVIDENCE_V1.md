# BOTTOM_EVIDENCE_V1 — the whole picture: how many independent axes agree (2026-10-13)

**Question (user).** "Single signals can be null in a study, but their combination may draw a different picture. We have a research problem — we don't see the whole." Test the whole directly, without mining: (A) count the independent validated axes present on/around a bar and test the ladder once; (B) give every signal to one model and read it once out of sample. Spec sealed `21265982d6d2ff04` (an earlier seal `755bf3f0` was amended before any VERIFY read: the CONF source was regenerated with a ticker column, see Notes). k = 2.

**Design.** S&P 500 + Nasdaq, close ≥ $21, 2021-10-01..2026-09-10. Anchor: **NEWLOW** (new 10-day low, 288,086) or **RETEST** (low ≤ 1 ATR from the 60-bar floor, floor touched ≥ 2× before, 194,100). Label: low holds 5 bars AND close ≥ close + 2·ATR within 20 (base 14 % MINE / 16 % VERIFY). Eight axes, each "present" if seen in t−2..t (🔄+ at t only): ① EDGE any book family · ② CONF ≥ MINE p80 · ③ 🔻💪 anatomy rev+RS · ④ ECHO 4H∧1H REV · ⑤ 🔄+ ≥ 50 or jump ≥ +25 · ⑥ volume ≥ 2× avg20 · ⑦ Wyckoff SC/spring or 25-bar coil ≤ 35 % · ⑧ close > EMA200 ∧ RS > EMA200. N = 0..8. Strata: pos20 quintile × anchor × (close−low)/ATR quartile × ATR% tercile × year (registered), and the same without the candle. Rows 482,186 (MINE 242,610 / VERIFY 239,576). Ladder PASS = Spearman ≥ 0.8 ∧ R = lift(N≥4)/lift(N≤1) CI lo > 1 (α 0.05/4) ∧ R > 1 in ≥ 4/5 years. Model PASS = AUC(full) − AUC(baseline) ≥ 0.02 with day-clustered CI > 0.

## A. Ladder — PASS (both strata sets)
| N | n VERIFY | raw bottom rate | lift, candle fixed | lift, no candle | xbook (hav rows) mean / median / win |
|---|---|---|---|---|---|
| 0 | 23,671 | **6.2 %** | 0.765 | 0.676 | −15.9 / −20.2 pp / 0.5 % (n 549) |
| 1 | 30,622 | 11.6 % | 0.888 | 0.811 | −6.2 / −10.3 / 5.6 % (5,081) |
| 2 | 38,594 | 14.3 % | 0.970 | 0.843 | −1.7 / −2.4 / 27 % |
| 3 | 53,680 | 16.0 % | 0.984 | 0.937 | −0.7 / −1.2 / 41 % |
| 4 | 54,831 | 18.9 % | 1.029 | 1.092 | −0.3 / −0.9 / 45 % |
| 5+ | 38,178 | **25.0 %** | **1.106** | **1.309** | +0.6 / −0.3 / 47 % |

Spearman **+1.00** both ways. R(≥4 / ≤1) with the candle fixed **1.256 [1.174, 1.349]**, years 2022 1.39 · 2023 1.18 · 2024 1.21 · 2025 1.34 · 2026 1.23; without the candle **1.549 [1.438, 1.670]**, every year ≥ 1.38. The same ladder holds inside each anchor (NEWLOW 6.6 → 25.6 %, RETEST 6.0 → 22.7 %).

Per axis, present vs absent (candle fixed): edge 1.055/0.929 · conf 1.039/0.913 · anatomy 1.091/0.986 · echo 1.048/0.965 · 🔄+ 1.065/0.975 · vol-climax 1.041/0.991 · structure 1.009/0.952 · quality 1.043/0.990. **Each axis alone is a few percent; together they are ×1.45 after the candle and ×4 raw.** This is the user's thesis measured.

Sensitivity (descriptive): the registered CONF cut (MINE p80) evaluated to **0.0** because conf_mine is ≤ 0 on 80 % of candidates, so axis ② effectively read "CONF not negative" (64 % prevalence). With CONF > 0 instead (7.6 %) the ladder is unchanged: 6.5 → 26.4 % raw, lift 0.78 → 1.13, R 1.242, ρ 1.00.

## B. Model — FAIL on the registered threshold (significant, but small)
AUC on VERIFY: baseline (pos20, clv, ATR%, RSI, anchor) **0.6696** · 8 axes only **0.6721** · all ~330 signals + axes **0.6868** → diff **+0.0171 [+0.0141, +0.0205]** — real, below the registered 0.02. Full-model deciles 4.4 % → 35.1 %. Gain: clv 25.7 %, ATR% 9.4, pos20 6.9, sig_t 6.1, RSI 4.9, tz_bull 4.1, **🔄+ 3.9, CONF 3.1, coil_floor 3.0, prebreak_watch 2.1, EDGE 2.0, ECHO 1.5, anatomy 1.0, structure 0.9** — the model rebuilds the same picture: location and candle first, then the axes, then a thin tail of individual signals.

## Notes
- `conf_oos/scored.parquet` joins the DB by row index; the nightly of 2026-10-13 rewrote history (split adjustments move rows across the close ≥ 5 filter) and the index no longer reproduces even at the 10-09 cutoff. `conf_oos/run.py` was re-run unchanged with a ticker column (`scored_tk.parquet`, 2,773,927 rows, 544 s) — code archived here. Any future study must use the ticker join.
- xbook is restricted to liquid rows (hav): N = 0/1 have 549 / 5,081 of them, so those two cells are thin; the direction (catastrophic at 0–1, ≈ average at 5+) is not in doubt.

## Verdict
- **The whole picture exists and is monotone.** Zero agreeing axes = 6 % bottoms and a near-certain loss; five or more = 25 % bottoms, 5/5 years, inside both anchor types, with or without the candle. No single axis does this; all eight contribute a little. The 🎯 Cluster-Bottom result generalises from edge families to every validated layer.
- **What the count buys is identification and a veto, not alpha**: xbook rises from −16 pp to ≈ 0 (median −0.3, win 47 %) — N ≤ 1 is where the money is lost; N ≥ 5 is "an ordinary book trade" at a real bottom. The 60-bar path with a 12·ATR trail is the limiting factor, as the exit-law work already showed.
- The model agrees with the ladder and adds +0.017 AUC on top — the individual signals carry a little beyond the eight axes, not a hidden structure. Null-in-isolation signals are mostly null-in-combination too; what combines is the AXES.
- Nothing built. A display of N (the evidence count) on the Superchart would be a legitimate, descriptive addition — the user decides.
