# EDGE_BOOSTER_V1 — 0/1 NULL: a count of helper minus harmer signals does not separate better from worse Edge fires out of sample

Seal `d1cb9f4219071481` (k = 1). Question (the user, 2026-12-14): improve what the Brain already trades by the extra correlation with the signals we own, even if the gain is small.
683,237 liquid-500 Edge fires 2004-26 (140 setups), 1,203 signals on the fire bar. Every comparison is against the other fires of the SAME setup on the SAME day, at matched ATR and price
(pair-level two-way residual of Book21 market excess M). Stage 1 picked 10 helpers and 10 harmers on 2004-12; the definition of each was read in the code before stage 2
(1 dropped: RS age 1-5 — its bins were designed after RS_AGE_V1 had read 2013-21); stage 2 read 2013 → 2021-06 once.

| window | TOP − BOT (score ≥ +3 vs ≤ −2), pp | 95 % CI (block) | bound (α 0.05) | raw M: top / middle / bottom |
|---|---|---|---|---|
| 2004-12 (mined, in sample) | **+0.97** | +0.64 … +1.31 | +0.69 | +0.58 / +0.20 / −0.46 |
| **2013 → 2021-06 (the test)** | **+0.02** | −0.30 … +0.33 | −0.24 | +0.15 / +0.23 / +0.15 |
| 2021-09 → 2026 | −0.23 | −0.70 … +0.23 | −0.64 | +1.07 / +1.19 / +1.29 |

Bar: ≥ +0.30 with the bound > 0 (WEAK ≥ +0.15). Verdict **NULL**.

- **Placebo (40 pipelines on outcomes moved between tickers of the same volatility class):** VERIFY mean +0.03, sd 0.13, p95 +0.27, max +0.29; in sample the search alone makes +0.76 on average.
  The real +0.02 sits in the middle (p = 0.49). The real in-sample +0.97 is only a little above what noise gives (+0.76).
- **Is there any persistent structure beyond the top-10 count?** Rank correlation, over all 1,196 signals, of the 2004-12 t with the 2013-21 t: +0.10; placebo mean +0.02, sd 0.07, p95 +0.12 — inside the noise.
- Score ladder on 2013-21: flat from −5 to +4 (−0.10 … +0.04); only the thin tails +5 … +8 (5 % of fires) are positive, and they are negative in 2021-26.
- Helpers only / harmers only: neither count orders the fires (2013-21).
- Years (TOP − BOT): 2013 +0.28, 2014 +0.93, 2015 −0.01, 2016 +0.32, 2017 −0.74, 2018 −0.33, 2019 −0.34, 2020 −0.50, 2021 +0.85, 2022 −1.08, 2023 +0.59, 2024 −0.23, 2025 −0.25, 2026 −0.41 → 5 of 14 positive.
- Price bands on 2013-21: < $21 −0.73, $21-89 −0.05, ≥ $89 +0.30. Without the 20 most frequent TOP tickers: +0.03. Inside RS-intact fires only: +0.09 (2021-26: +0.55, one of many descriptive cuts).
- Above ⚖️ ev_n (2021-26 only; the evidence store is empty before 2021-05): −0.23 → −0.23 with ev_n in the cell; mean ev_n is the same in TOP and BOT (4.13 / 4.14) — the score is unrelated to the evidence count.

The 20 frozen signals, unadjusted and descriptive (arm minus rest, pp; 2013-21 / 2021-26):

| helpers (2004-12 t) | 2013-21 | 2021-26 | harmers (2004-12 t) | 2013-21 | 2021-26 |
|---|---|---|---|---|---|
| Wyckoff v2 accumulation states 1-4 (+5.7) | −0.13 | −0.25 | PHYS E0: ATR not compressed (−8.5) | −0.11 | +0.17 |
| PHYS E1: middle ATR compression (+5.0) | −0.08 | −0.13 | ATR change, 4th quintile (−4.5) | −0.08 | +0.12 |
| RSI 35-50 (+4.6) | +0.02 | −0.23 | RS age 1-5 days (−4.3) — dropped by the audit | +0.06 | −0.09 |
| 20-day return, 2nd-lowest quintile (+4.5) | +0.09 | +0.09 | at the EMA200 (−4.2) | +0.23 | −0.06 |
| ATR change, 2nd-lowest quintile (+4.5) | +0.03 | −0.10 | 15m: opening bar ≥ 3× (−4.2) | 0.00 | +0.19 |
| Wyckoff v2 state 1: selling climax (+4.1) | 0.00 | −0.08 | close > EMA50 (−4.1) | +0.11 | +0.09 |
| CCI −200 … −100 (+3.9) | **+0.16** | **+0.13** | 1H: opening hour heavy (−3.9) | +0.07 | +0.18 |
| OVD cd30 (+3.4) | **+0.12** | **+0.06** | PHYS S2U: 2 of 3 EMA alignments up (−3.8) | +0.02 | −0.27 |
| RSI 2nd-lowest quintile (+3.3) | −0.01 | −0.01 | ATR change, top quintile (−3.6) | −0.07 | +0.11 |
| L5 code PS-R2L (+3.3) | **+0.21** | **+0.55** | 15m flat volume profile (−3.5) | −0.17 | +0.14 |

- Four helpers keep a positive sign in both later windows — PS-R2L, CCI −200…−100, OVD cd30, low 20-day return: all "oversold / late-day buying" marks, the same theme as the one-bar search
  (UP_COMBO_MINE_V1). These are 20 unadjusted reads, +0.1 … +0.2 pp: a note, not a finding. No harmer keeps its sign in both windows.
- The strongest 2004-12 statistics (t −8.5, +5.7: the volatility-compression classes and the Wyckoff accumulation state) vanish or reverse later.

Conclusion: inside one setup on one day, our signals do not tell the better fire from the worse one on years the search did not see. The only within-setup orderer on record stays ⚖️ ev_n
(WITHIN_SETUP_V1, +0.87 pp) and the ev ≤ 1 veto. Nothing in the Brain changes.

Method notes: pre-seal review by one independent agent (10 fixes before sealing, listed in spec.json); two-way fits converged (max 68 sweeps, < 1e-9); placebo coverage 86 %
(90 % in the lowest ATR quintile, 76 % in the highest — its percentile is somewhat optimistic; the block bound is the main guard, and both say NULL).
