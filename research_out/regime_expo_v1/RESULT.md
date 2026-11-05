# REGIME_EXPO_V1 — R2 VOL-TARGET BETTER · R1 trend / R3 breadth NO_CLEAR_DIFFERENCE (seal 5f23e076021c7a71, run 2026-11-05)

10-slot book_equal Edge account (2,203,508 hist candidates 2004-21, random daily order, Book exit), 50 paired runs per arm,
placebo = each rule's calendar circularly shifted 10× (same share of reduced days). BASE (always 10): Sharpe 0.10 / 0.23,
maxDD −68 % / −50 %, CAGR −0.6 % / +2.6 % (MINE / VERIFY).

| rule | days restricted | Sharpe better MINE / VERIFY | Sharpe arm vs BASE (MINE · VERIFY) | maxDD arm (MINE · VERIFY) | placebo p90 beaten | 2022-26 prod (better of 50) | verdict |
|---|---|---|---|---|---|---|---|
| R1 SPY < EMA200 → 5 | 19 % | 33 / 40 | 0.14 · 0.44 | −44 · −37 | MINE no / VERIFY yes | 27 | NO_CLEAR_DIFFERENCE |
| **R2 vol-target 16 %** | 27 % | **44 / 44** | **0.22 · 0.36** | **−43 · −31** | **yes / yes** | **14** (Sharpe 0.02 vs 0.13) | **BETTER** |
| R3 breadth low tercile → 5 | 32 % | 36 / 35 | 0.19 · 0.35 | −52 · −31 | no / no | 16 | NO_CLEAR_DIFFERENCE |

Crises, median return (BASE → R2): 2008 −50.8 → −22.9 · GFC −47.1 → −28.8 (DD −65 → −40) · 2009 +18.8 → +20.5 ·
COVID −28.3 → −14.5 · 2020 −1.0 → +15.1 · 2022 −19.1 → −17.8. Mean slots used 9.0 (vs 10).

Caveat — HOLDOUT 2022-26 (descriptive): R2 better in only 14/50 runs, Sharpe 0.02 vs 0.13, CAGR −1.3 vs +0.5 %, maxDD
about equal; the cost sits in 2024-25 (2025 −4.9 vs +4.4: cut after the April crash, missed the V-rebound). The rule is
insurance that paid in 2008 / 2020; 2022-26 had no crash of that kind. Today (SPY 20-day vol 11 %): 10 slots; in the last
year it would have used 8-9 slots on 23 days.
