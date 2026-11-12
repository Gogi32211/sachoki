# RESERVE_MASS_V1 — RESULT: 0/2 (both first-test STOP) — the reserve does not catch the mass-day edge   seal c60b7de6f18d639f

Account medians over 50 paired runs (Edge book, Book exit, 15 bp/side; SPY sleeve 5 bp/side). 520 mass signal days 2004-21 (28.9 / yr; median 975 candidates vs 432 on all days).

| arm | MINE 2004-12 Sharpe / maxDD / CAGR | VERIFY 2013-21 Sharpe / maxDD / CAGR | HOLDOUT 2022-26 prod Sharpe / CAGR |
|---|---|---|---|
| BASE (10 slots, cash 0) | 0.099 / −67.4 / −0.56 | 0.235 / −50.2 / 2.71 | 0.161 / 1.22 |
| RM (7 slots, 10 after a mass day, idle → SPY; SPY 14.8 %) | 0.002 / −71.3 / −2.95 | 0.396 / −44.6 / 6.15 | 0.288 / 3.95 |
| BLEND (10 slots × 0.85, idle → SPY; SPY 15.4 %) | 0.115 / −65.6 / −0.07 | 0.321 / −45.3 / 4.28 | 0.248 / 2.96 |
| SPY buy-and-hold | 0.236 / −56.5 / 2.79 | 0.878 / −34.1 / 14.01 | 0.639 / 10.06 |

| test | MINE | VERIFY | verdict |
|---|---|---|---|
| H1 timing: RM − BASE vs random release days (placebo median / p90) | −0.090 vs −0.035 / +0.022 → excess −0.055 | +0.220 vs +0.225 / +0.320 → excess −0.005 | NULL (first-test STOP) |
| H2 RM vs BLEND (same SPY weight), paired | ΔSharpe −0.088, better 15/50, ΔmaxDD −5.6 | +0.110, 35/50, −0.3 | NULL (first-test STOP) |

- **Mass-day timing adds nothing.** Opening the reserve on random days gives the same account as opening it after mass days (VERIFY
  +0.220 vs placebo median +0.225); in 2004-12 the mass-day timing is worse than random (GFC: RM −58 % vs BASE −47 % — mass days in
  2008 meant buying into the crash).
- **The reserve hardly fills when it matters:** median 0.9 extra positions per release day. Mass days cluster, so after the first one the
  3 reserve slots are already taken and stay taken until their exits (RM uses 8.5 slots on average).
- **The VERIFY gain of RM over BASE (+0.20 Sharpe, +5 pp CAGR) is SPY beta in a strong market** — random release days reach the same
  number. BLEND vs BASE: better Sharpe in 46/50 and 50/50 runs, maxDD 2-4 pp shallower — simply holding ~15 % SPY beside the book helps
  a little in every window (descriptive; not a sealed test). The edge-per-trade on mass days (+3.5 %) stays out of reach of a
  slot-limited account.
- Post-hoc (not a hypothesis yet): RM beats BLEND in VERIFY (+0.11, 35/50) with or without mass-day timing — the 7-slot cap itself; MINE
  says the opposite (−0.09). Era-dependent, no claim.
