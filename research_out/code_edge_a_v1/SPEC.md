# CODE_EDGE_A_V1 — spec (sealed 2026-12-14; the user's "ki" on the three-candidate test)

Base set: liquid-500 rows with an EDGE fire and row score A ≥ 20: 302,909 rows (2,086 tickers, 5,590 days; 2004-12 126,121 · 2013-21H1 111,452 · 2021H2-26 65,336).
EDGE = hist atoms to 2021-06-30, prod EDGEP from 2021-07-01 (the first version left a 2021-H2 hole; fixed before sealing).
Candidates: Z4 (5,738), Z2 (27,980), T3 (27,373). Statistic: M of the arm minus the rest of the base set (day + cell effects removed). Windows: MINE ≤ 2012, VERIFY 2013 – 2021-06, HOLDOUT 2021-07 → (EDGEP).
**Exposure:** the candidates were picked from tables over MINE and VERIFY → a pass is a FORWARD_CANDIDATE only; a NULL is decisive. First test: MINE difference < +0.19 pp → STOP.
Contract: PASS, no warning. No independent review this time (see spec.json).
