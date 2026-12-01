# A_EDGE_V1 — DESCRIPTIVE (user 2026-12-01 "magali A qula + EDGE ?"), 2004-26, win/loss without the Book

Entry open t+1, exit close t+h. EDGE = any Edge fire on t (2004-21 hist replay atoms EDGE:*, 2021-07+ v4:x_edges_any). A = frozen v3.

| h20 | liquid 2004-21 win % · PF · mean | liquid 2022-26 win % · PF · mean · loss>10 % | full 2022-26 win % · PF · mean |
|---|---|---|---|
| A ≥ 20 + EDGE | 55.4 · 1.21 · +0.63 | 53.7 · 1.28 · +0.91 · 10.9 | 52.8 · 1.24 · +0.85 |
| EDGE with A < 20 | 55.9 · 1.24 · +0.73 | 53.1 · 1.29 · +0.98 · 10.9 | 52.4 · 1.23 · +0.85 |
| A ≥ 20 without EDGE | 54.5 · 1.18 · +0.60 | 50.4 · 1.05 · +0.22 · 14.6 | 49.1 · 0.97 · −0.15 |
| all bars | 55.0 · 1.21 · +0.67 | 51.4 · 1.14 · +0.56 · 13.6 | 49.9 · 1.03 · +0.13 |

- A adds nothing to an EDGE fire: A+EDGE − EDGE-alone by year (vs market) is positive in 5/18 (liquid 2004-21) and 2/5 (2022-26) years;
  h5/h10 identical (52.5 % / PF 1.13 both, liquid 2022-26).
- EDGE is what helps: high A WITHOUT an EDGE fire is below average in 2022-26 (liquid 50.4 %, PF 1.05, more −10 % losses 14.6 %).
- 2004-21: all four groups within ±1 pp of the base — EDGE hist fires themselves are weak there (20-year retest: core edges ~+0.5 Book only).
- Confirms A_SCORE_CONTEXT_V1 (EDGE inside A dec10 +0.12 vs +0.61 outside, 0/5 years): A and EDGE are redundant, not additive.

## + 🏆 RS (user "magali A + EDGE + RS?") — run_rs.py → RESULT_RS.json. RS = lake C:rs = 1 (48 % of eligible bars)

| h20, liquid-500 | 2004-21 win % · PF · mean | 2022-26 win % · PF · mean · loss>10 % |
|---|---|---|
| A ≥ 20 + EDGE + RS | 56.5 · 1.27 · +0.80 | 54.9 · 1.34 · +1.08 · 10.3 |
| EDGE + RS, A < 20 | 57.0 · 1.30 · +0.86 | 54.3 · 1.38 · +1.20 · 10.2 |
| A ≥ 20 + EDGE, no RS | 54.4 · 1.15 · +0.48 | 52.8 · 1.23 · +0.79 |
| EDGE, no RS, A < 20 | 55.0 · 1.20 · +0.61 | 52.2 · 1.24 · +0.81 |
| A ≥ 20 + RS, no EDGE | 55.0 · 1.20 · +0.62 | 50.8 · 1.06 · +0.25 |
| all bars | 55.0 · 1.21 · +0.67 | 51.4 · 1.14 · +0.56 |

- A still adds nothing on top of EDGE + RS (A+EDGE+RS − EDGE+RS by year: 6/18 and 2/5 liquid; 9/18 and 3/5 full).
- RS is the part that helps: EDGE with RS vs without ≈ +2 pp win and PF +0.1 in both periods (pooled); by year RS adds to A+EDGE
  in 9/18 · 4/5 (liquid) and 11/18 · 3/5 (full) — consistent with the RS gate already in the Brain, not a new finding.
- High A without EDGE stays weak in 2022-26 even with RS (50.8 %, PF 1.06).

## Max up / max down within 20 days (user 2026-12-01) — run_mfe.py → RESULT_MFE.json
Entry open t+1, bars t+1..t+20, high/low. Liquid-500.

| | 2022-26 max up median · max down median | ≥ +10 % / ≤ −10 % reached | +10 % first / −10 % first / neither | 2004-21 +10 first / −10 first |
|---|---|---|---|---|
| A ≥ 20 + EDGE + RS | +5.8 · −5.0 | 27.0 / 23.0 | 25.5 / 21.4 / 53.1 | 20.3 / 19.3 |
| EDGE + RS, A < 20 | +6.0 · −5.1 | 27.5 / 23.7 | 26.0 / 22.0 / 52.0 | 20.4 / 18.8 |
| A ≥ 20 + EDGE, no RS | +5.8 · −5.2 | 27.6 / 24.0 | 26.3 / 22.5 / 51.2 | 20.1 / 18.6 |
| EDGE, no RS, A < 20 | +5.9 · −5.3 | 27.8 / 24.6 | 26.3 / 22.9 / 50.8 | 20.6 / 18.6 |
| A ≥ 20 + RS, no EDGE | +5.7 · −5.7 | 27.1 / 27.9 | 25.2 / 25.3 / 49.4 | 20.7 / 19.9 |
| all bars | +6.0 · −5.7 | 29.6 / 28.0 | 27.4 / 25.6 / 47.0 | 21.9 / 20.1 |

- The excursion ranges are nearly the same for every group; EDGE fires come with a slightly NARROWER path (fewer −10 % touches, but
  also fewer +10 % ones). The up/down asymmetry: EDGE groups 2022-26 ≈ 1.18 (+10 % first vs −10 % first) vs 1.07 all bars; 2004-21 ≈ 1.05-1.10 everywhere.
- A ≥ 20 changes nothing; A ≥ 20 + RS without EDGE is symmetric (25.2 / 25.3) with the widest downside.

## Filters on EDGE + RS (user 2026-12-01 "ki, gaushvi") — run_filters.py → RESULT_FILTERS.json
Base = any EDGE fire ∧ C:rs = 1. Inside the base, WITH vs WITHOUT each filter; h20 win/loss (entry open t+1) + 20-day range.
Liquid-500: base 2004-21 n 284,893 (56.6 % · PF 1.28), 2022-26 n 60,075 (54.0 % · PF 1.41, range +5.9 / −5.1, +10 first 26.0 / −10 first 21.7).

| filter (share of base) | 2004-21 with vs without (win % · PF) | 2022-26 with vs without (win % · PF · mean) | years with better win (04-21 · 22-26) |
|---|---|---|---|
| RS age ≥ 21 d (72 %) | 56.7 · 1.30 vs 56.4 · 1.22 | 54.5 · 1.47 · +1.46 vs 52.8 · 1.26 · +0.87 | 11/18 · 4/5 (full 13/18 · 5/5) |
| 🕐 1H-DR (17 %) | 57.9 · 1.35 vs 56.4 · 1.26 | 57.4 · 1.72 · +1.96 vs 53.3 · 1.35 · +1.14 | 11/18 · 5/5 (full 14/18 · 5/5) |
| 🥇 lead-in-lag (1 %) | 56.0 · 1.13 vs 56.6 · 1.28 (full PF 0.95, mean −0.22) | **67.3 · 2.85 · +4.06** vs 53.8 · 1.39 (n 683, 235 days) | 12/18 · 5/5 — 2022-26 only; built on that era (post-hoc) |
| ⛔ sub-200 rally (1 %) | 52.2 · 0.98 vs 56.7 · 1.28 | 52.3 · 1.04 vs 54.0 · 1.41 | 9/17 · 2/5 — veto confirmed (PF) |
| 💎 $21-89 (66 % / 33 %) | 56.6 · 1.26 vs 56.7 · 1.31 | 54.8 · 1.48 vs 53.6 · 1.36 | 11/18 · 4/5 — mixed |
| 🕯️ mid close (20 %) | 56.7 · 1.30 vs 56.6 · 1.27 | 53.5 · 1.36 vs 54.1 · 1.42 | 7/18 · 2/5 — nothing |
| SPY↑ (77 % / 70 %) | 56.0 · 1.27 vs **58.8 · 1.29** | 52.0 · 1.25 vs **58.6 · 1.85** | **1/15 · 0/4** — EDGE+RS does better when SPY is DOWN (wider range: −5.7 vs −4.0 median max down 2004-21) |

Reading: RS age ≥ 21 and 1H-DR (both already live in the Brain) are the two consistent add-ons; sub-200 veto holds; lead-in-lag looks
huge only in 2022-26 (where it was designed) and is negative in 2004-21 → not trustworthy yet; $21-89 and mid close ≈ nothing;
SPY regime: the dip-buying EDGE fires pay more in a falling market (post-hoc, consistent with the regime-timing notes).
