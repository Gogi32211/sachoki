# Phase 2 — what decides WHICH trades the Brain takes and HOW, on 2004-2021 (draft for the user's approval)

The Brain picks among fired Edge setups by (1) core tier, (2) the registry's historical MEDIAN of the edge (measured on
2021-26), (3) ⚖️ ev_n inside one setup; it enters with the 🎯 pullback order (dip-and-reclaim under the fire bar's low,
5 bars) and runs `book_equal` (15 % stop, ATR×12 trail, 60 bars, 10 equal slots). Phase 1 tested the gates; phase 2
tests these choices on the 18 independent years. All on the 20-year DB + hist stores, hbook Book with amendment A1.

| # | question | deciding test (sealed before any number) |
|---|---|---|
| P2-1 | Does the 2021-26 per-setup median the Brain ranks by predict 2004-21 per-setup Book.adj? | Spearman ρ over setups (n ≥ 100 both eras); PASS = ρ ≥ 0.30 and permutation p < 0.05; else the median ordering is noise and tier/median should not drive selection |
| P2-2 | ⚖️ ev_n inside a setup (WITHIN_SETUP_V1: top half − bottom half +0.87 on 2024-26) | same statistic per (day, setup) group on 2004-21; PASS = ≥ +0.5 pp, 95 % day-clustered bound > 0, ≥ 12/18 years |
| P2-3 | 🎯 pullback entry vs next-open entry | paired per fire: Book.adj of the pullback fill (reclaim under the fire low within 5 bars; no fill = no trade, counted) vs next open; PASS = pullback ≥ +0.5 pp per filled trade AND ≥ 12/18 years, with the fill rate reported |
| P2-4 | book_equal account on 2004-21 | 10-slot equal-weight simulation over all Brain-eligible setups (fill order = the Brain's ranking), CAGR / max DD / Sharpe vs SPY per year; descriptive (no pass bar) — the "Brain account ≈ 0" question on 18 years |
| P2-5 | BUY score two-sided veto (RSI ≥ 60 EXT / < 28) | within-setup on − off on 2004-21; same verdict rules as GATES_HIST_V1 |

Multiplicity: P2-1/2/3/5 = k 4 (α 0.05/4); P2-4 descriptive. Each test reports 2021-26 next to 2004-21.
Consequence: results go to the user; nothing in the Brain changes automatically.
