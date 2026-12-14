# Z4_T9_SEQ_V1 — spec (sealed 2026-12-14; the user's "okki")

Z4 (EDGE fire + A ≥ 20) and then the FIRST T9 within 3 bars. SEQ events: 2004-12 640 · 2013-21H1 721 · 2021H2-26 324 (723 tickers, 880 days); 27.4 % of Z4B bars are followed by a T9 in 3 bars.
Ordinary T9: 124,702; Z4B rows: 5,738. Contract PASS. Sequence logic brute-force checked (0 mismatches).
H1: SEQ vs ordinary T9; H2: waiting for T9 vs entering at the Z4B bar (overlapping groups, said openly). M = market excess, next open, Book exit; day + cell effects removed (colour not in the cell).
Windows: MINE ≤ 2012, VERIFY 2013 – 2021-06, HOLDOUT 2021-07 → (EDGEP). First test per hypothesis: MINE diff < +0.19 pp → STOP. Z4 was picked from tables and failed CODE_EDGE_A_V1 → a pass is a FORWARD_CANDIDATE only. No independent review (see spec.json).
