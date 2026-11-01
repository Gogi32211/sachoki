# SLOTS_V1 — sealed spec (2026-11-01, user "ki, daamtkice da daiwye")

RANK_POOL_V1: inside a day's pool (~400 candidates) the order is a lottery — the edge is in the POOL. Question: how many
equal slots should the paper book hold to capture it?

## Book simulation (one per window, fresh $10,000)
Pool = RANK_POOL_V1's (registry long setups from edge_hist v1+v2, the spine's pick per ticker-day, Book21 rows, b.ok).
Each trading day: (1) positions whose Book21 trail_v2 exit bar is today close at their Book return (15 bp each side already
inside) minus **$1 per side**; (2) free slots are filled with yesterday's candidates (entry = today's open) in the live order
(core → registry setup median → ev_n), skipping tickers already held; size = previous close's equity / N, capped by cash;
(3) equity = cash + open positions marked at today's close. Slots N ∈ {5, 10, 20, 40, 80}. Random-order replicate:
20 seeds per N (fill order shuffled each day). Windows: MINE 2004-01-02..2012-12-31, VERIFY 2013-01-02..2021-09-30
(fires end 2021-09-30). Benchmarks: SPY and IWM buy-and-hold on the same days.
Metrics: CAGR, annualised Sharpe (daily returns, rf 0), max drawdown, return per calendar year, invested share.

## T0 — deciding first test (MINE, live order)
**STOP if Sharpe(40) − Sharpe(10) < +0.15.**

## Main (k = 4: N 5 / 20 / 40 / 80 vs 10)
N* = the N in {20, 40, 80} with the highest MINE Sharpe (chosen on MINE only).
**SUPPORTED:** Sharpe(N*) − Sharpe(10) ≥ +0.2 in MINE and in VERIFY; N* beats 10 in ≥ 12 of 18 calendar years; max
drawdown of N* not worse than 10's by > 5 pp in either window; and the random-order median shows ≥ +0.2 in both windows.
**WEAK:** ≥ +0.1 in both windows. Else NULL. A result changes nothing in the Brain without the user's yes.
