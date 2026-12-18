---
name: quant-calc
description: Exact, local trading math — Black-Scholes price + greeks, implied volatility, multi-leg option payoff (breakevens, max P/L), put-call parity, position size from risk % / stop / ATR, Kelly, VaR / CVaR (historical, normal, Cornish-Fisher), performance stats of a return or equity series (CAGR, vol, Sharpe, Sortino, Calmar, max DD, ulcer, beta / alpha / IR vs a benchmark, PSR), leverage after financing, drawdown recovery. Use it whenever a number like these is needed — "რამდენი აქცია ვიყიდო", "ოფციონის ფასი / დელტა / IV", "Sharpe / maxDD / VaR გამოთვალე", "Kelly", "breakeven", "посчитай", "calculate" — instead of computing it in prose. No external service; nothing leaves the machine.
---

# quant-calc — deterministic trading math

The point: numbers come from tested code, never from mental arithmetic. One script, JSON out.

```bash
Q=".claude/skills/quant-calc/scripts/qcalc.py"; PY=backend/.venv/bin/python
$PY $Q bs     --S 100 --K 105 --days 30 --r 0.045 --sigma 0.35 --type call   # price + greeks
$PY $Q iv     --S 100 --K 105 --days 30 --r 0.045 --price 2.10 --type call   # implied vol
$PY $Q parity --call 6.1 --put 4.9 --S 100 --K 100 --T 0.25 --r 0.045
$PY $Q payoff --legs '[{"type":"call","side":"long","strike":100,"premium":5,"mult":100}]'
$PY $Q size   --equity 100000 --risk-pct 1 --entry 50 --stop 48 [--max-pos-pct 10]
$PY $Q size   --equity 100000 --risk-pct 1 --entry 50 --atr 1.2 --atr-mult 2
$PY $Q kelly  --win-rate 0.55 --payoff 1.4          # or --file returns.csv --col r
$PY $Q stats  --file strat.parquet --col ret [--kind equity] --bench spy.csv --bench-col ret --rf 0.04
$PY $Q var    --file strat.csv --col ret --alpha 0.05 [--method cornish-fisher]
$PY $Q lever  --asset-return 0.10 --weight 1.5 --rf 0.04 --spread 0.01
$PY $Q dd     --drawdown 0.35 | --loss 0.02 --streak 10
```

Library use inside a study: `sys.path.insert(0, ".claude/skills/quant-calc/scripts"); import qcalc as q` →
`q.bs(...)`, `q.implied_vol(...)`, `q.perf_stats(rets, bench)`, `q.var_cvar(...)`, `q.size(...)`.

## Conventions (state them in the answer)
- Rates, vol, returns are decimals (0.2 = 20 %). `--T` in years or `--days` calendar days (/365).
- Greeks: `theta_per_day` per calendar day, `vega_per_1pct` and `rho_per_1pct` per 1 percentage point.
- Option `premium` is per unit; set `"mult":100` for US equity contracts.
- `stats` assumes 252 periods/year (`--periods` to change); `--kind equity` converts levels to returns.
  `psr_vs_0` comes from `backend/overfit_stats.py` (same PSR as the sealed studies).
- VaR / CVaR are positive one-period loss fractions.

## Boundaries
- **Calculator, not a verdict.** A Sharpe or VaR printed here says nothing about edge. Whether something
  predicts returns goes through **sealed-study** (Book21, block bound) — never through `stats` alone.
- Black-Scholes is European, constant vol, no early exercise; say so for American options near dividends.
- Kelly from estimated inputs overstates; report half-Kelly next to it.
- Never personalised advice: give the numbers and the assumptions, the decision is the user's.

## Verify after any change
`backend/.venv/bin/python .claude/skills/quant-calc/scripts/test_qcalc.py` → must print `ALL PASS`
(Hull textbook BS values, IV round trips, greeks vs finite differences, condor breakevens, sizing, VaR, beta, leverage).
