# CLUSTER_CAP_V1 — sealed (2026-11-10)

**Question.** The account is a 10-slot book_equal: Book exit with a 15 % stop and ATR×12 trail, the same candidate stream as CORE_ACCOUNT_HIST_V1 "ALL", 2004-21. Does capping each correlation cluster at ≤ 2 open positions lower the max drawdown without hurting Sharpe / CAGR?

**Cluster.** Formed at each fill from the open positions plus the filling ticker. Average linkage on 1 − ρ, using 60-day daily returns that end the day before the fill, cut at ρ ≥ 0.5. Causal.

**Arms.**
- BASE: no cap.
- CAP: the cluster cap.
- PLACEBO: random skips at CAP's skip rate, same seed.

25 tie-break seeds per window. Statistics are medians over seeds of the per-seed difference vs BASE.

**First test (MINE, first 5 seeds).** STOP if the cap skips < 5 % of fills or the median ΔmaxDD is < +3 pp.

**Hypotheses** (k = 2). Both must hold in MINE 2004-12 and in VERIFY 2013 to 2021-09.
- **H1:** median ΔmaxDD ≥ +5 pp and above PLACEBO.
- **H2:** median ΔSharpe ≥ −0.05 and median ΔCAGR ≥ −1 pp.

**Verdict.** SUPPORTED = H1 and H2 both pass. Else NULL.

**Prior: low.** PORTFOLIO_RISK_V1 failed both a pairwise corr > 0.7 filter and a sector cap. The worst drawdowns were market beta.

**Action.** If SUPPORTED, a Brain risk-rule proposal goes to the user, who decides.
