"""Reference checks for qcalc. Run: backend/.venv/bin/python .claude/skills/quant-calc/scripts/test_qcalc.py"""
import math
import os
import sys

import numpy as np
from scipy import stats as st

sys.path.insert(0, os.path.dirname(__file__))
import qcalc as q

fails = []


def check(name, got, want, tol):
    ok = abs(got - want) <= tol
    print(f"{'PASS' if ok else 'FAIL'}  {name}: got {got:.6f} want {want:.6f}")
    if not ok:
        fails.append(name)


# Black-Scholes textbook case (Hull): S=K=100, T=1, r=5 %, σ=20 %
c = q.bs(100, 100, 1, 0.05, 0.2, kind="call")
p = q.bs(100, 100, 1, 0.05, 0.2, kind="put")
check("BS call", c["price"], 10.450584, 1e-5)
check("BS put", p["price"], 5.573526, 1e-5)
check("call delta", c["delta"], 0.636831, 1e-5)
check("gamma", c["gamma"], 0.018762, 1e-5)
check("vega per 1pt", c["vega_per_1pct"], 0.375240, 1e-5)
check("put-call parity", q.parity(c["price"], p["price"], 100, 100, 1, 0.05)["gap"], 0.0, 1e-9)
# Hull 15.6: S=42 K=40 T=0.5 r=10 % σ=20 % → call 4.76, put 0.81
check("Hull call 4.76", q.bs(42, 40, 0.5, 0.1, 0.2)["price"], 4.7594, 1e-3)
check("Hull put 0.81", q.bs(42, 40, 0.5, 0.1, 0.2, kind="put")["price"], 0.8086, 1e-3)
# Implied vol round trip
check("IV round trip", q.implied_vol(c["price"], 100, 100, 1, 0.05), 0.2, 1e-8)
check("IV put w/ div", q.implied_vol(q.bs(90, 100, 0.3, 0.04, 0.55, 0.02, "put")["price"],
                                     90, 100, 0.3, 0.04, 0.02, "put"), 0.55, 1e-8)
# Greeks vs finite differences
h = 1e-4
num_delta = (q.bs(100 + h, 100, 1, .05, .2)["price"] - q.bs(100 - h, 100, 1, .05, .2)["price"]) / (2 * h)
check("delta = dC/dS", c["delta"], num_delta, 1e-6)
num_theta = (q.bs(100, 100, 1 - 1 / 365, .05, .2)["price"] - c["price"])
check("theta/day ≈ ΔC over 1 day", c["theta_per_day"], num_theta, 2e-4)

# Payoff: long 100 call @ 5 → breakeven 105, loss capped at −5, profit unlimited
pf = q.payoff([{"type": "call", "side": "long", "strike": 100, "premium": 5}])
check("call breakeven", pf["breakevens"][0], 105, 1e-3)
check("call max loss", pf["max_loss"], -5, 1e-9)
assert pf["max_profit"] == "unlimited"
# Iron condor 90/95/105/110, net credit 2 → breakevens 93 and 107
ic = q.payoff([{"type": "put", "side": "long", "strike": 90, "premium": 0.5},
               {"type": "put", "side": "short", "strike": 95, "premium": 1.5},
               {"type": "call", "side": "short", "strike": 105, "premium": 1.5},
               {"type": "call", "side": "long", "strike": 110, "premium": 0.5}], 50, 150)
check("condor BE low", ic["breakevens"][0], 93, 1e-3)
check("condor BE high", ic["breakevens"][1], 107, 1e-3)
check("condor max profit", ic["max_profit"], 2, 1e-9)
check("condor max loss", ic["max_loss"], -3, 1e-9)

# Sizing: 100k, 1 % risk, entry 50 stop 48 → 500 shares
s = q.size(100_000, 1, 50, 48)
check("size shares", s["shares"], 500, 0)
check("size ATR stop", q.size(100_000, 1, 50, atr=1.0, atr_mult=2)["shares"], 500, 0)
check("size cap", q.size(100_000, 1, 50, 49.9, max_pos_pct=10)["shares"], 200, 0)

# Kelly: p=0.6, b=1 → 0.2
check("kelly binary", q.kelly(0.6, 1)["kelly"], 0.2, 1e-12)

# VaR: normal method on N(0, 1 %) sample ≈ 1.645 %
rng = np.random.default_rng(20261124)
x = rng.normal(0, 0.01, 400_000)
check("VaR normal 5 %", q.var_cvar(x, 0.05, "normal")["VaR"], 0.016449, 1e-4)
check("VaR hist 5 %", q.var_cvar(x, 0.05, "historical")["VaR"], 0.016449, 2e-4)
check("CVaR normal 5 %", q.var_cvar(x, 0.05, "normal")["CVaR"], 0.020627, 1e-4)
check("VaR alpha 0.95 read as 5 % tail", q.var_cvar(x, 0.95, "normal")["VaR"], 0.016449, 1e-4)

# Stats: constant +0.1 %/day for 252 days → CAGR = 1.001^252 − 1, max_dd 0
r = np.full(252, 0.001)
ps = q.perf_stats(r)
check("CAGR const", ps["cagr"], 1.001 ** 252 - 1, 1e-12)
check("maxDD const", ps["max_dd"], 0.0, 1e-12)
# Drawdown: +100 % then −50 % → −50 %
check("maxDD", q.max_drawdown([1.0, -0.5])["max_dd"], -0.5, 1e-12)
# Beta: strategy = 2× bench → beta 2
b = rng.normal(0.0004, 0.01, 2000)
check("beta 2x", q.perf_stats(2 * b, b)["beta"], 2.0, 1e-9)

# Leverage: 10 % asset, w=1.5, rf 4 %, spread 1 % → 15 − 2.5 = 12.5 %
check("lever 1.5x", q.lever(0.10, 1.5, 0.04, 0.01)["levered_return"], 0.125, 1e-12)
check("recover 50 % dd", q.dd_math(0.5)["gain_to_recover"], 1.0, 1e-12)

# ── simulation: analytic moments ──
X = q.simulate("gbm", 1.0, 252, 40000, x0=100, mu=0.08, sigma=0.3)
check("GBM E[S_T]=S0·e^{μT}", X[:, -1].mean(), 100 * math.exp(0.08), 0.6)
check("GBM median=S0·e^{(μ−σ²/2)T}", np.median(X[:, -1]), 100 * math.exp(0.08 - 0.045), 0.6)
X = q.simulate("ou", 2.0, 500, 40000, x0=1.0, kappa=1.5, theta=0.0, sigma=0.4)
check("OU mean", X[:, -1].mean(), math.exp(-3.0), 0.005)
check("OU var", X[:, -1].var(), 0.16 / 3 * (1 - math.exp(-6.0)), 0.002)
X = q.simulate("cir", 3.0, 750, 40000, x0=0.02, kappa=0.8, theta=0.05, sigma=0.1)
check("CIR mean", X[:, -1].mean(), 0.05 + (0.02 - 0.05) * math.exp(-2.4), 0.001)
assert X.min() >= 0, "CIR went negative"
X = q.simulate("merton", 1.0, 252, 40000, x0=100, mu=0.05, sigma=0.2, lam=1.0, mj=-0.1, sj=0.15)
check("Merton compensated mean", X[:, -1].mean(), 100 * math.exp(0.05), 0.8)
X = q.simulate("heston", 1.0, 252, 40000, x0=100, mu=0.05, v0=0.04, kappa=2.0, theta=0.04, xi=0.3, rho=-0.7)
check("Heston E[S_T]", X[:, -1].mean(), 100 * math.exp(0.05), 0.6)
lr = np.log(X[:, -1] / 100)
assert ((lr - lr.mean()) ** 3).mean() < 0, "Heston ρ<0 should give negative skew"
print("PASS  Heston ρ=−0.7 → negative skew")
sm = q.sim_summary(q.simulate("gbm", 1.0, 252, 20000, x0=100, mu=0.0, sigma=0.3), barrier_down=80)
# reflection principle, μ≈0 in log terms (ν = −σ²/2): P(min ≤ B) ≈ 2·N(ln(B/S0)/(σ√T)) roughly; check ballpark
check("barrier touch ballpark", sm["p_touch_down"], 2 * st.norm.cdf(math.log(0.8) / 0.3), 0.06)

# ── weights ──
s1, s2, r12 = 0.2, 0.3, 0.2
C = np.array([[s1 * s1, r12 * s1 * s2], [r12 * s1 * s2, s2 * s2]])
w_mv = (s2 * s2 - r12 * s1 * s2) / (s1 * s1 + s2 * s2 - 2 * r12 * s1 * s2)
check("min-var 2-asset analytic", q.weights("minvar", C)[0], w_mv, 1e-5)
D = np.diag([0.1 ** 2, 0.2 ** 2, 0.4 ** 2])
iv = np.array([1 / 0.1, 1 / 0.2, 1 / 0.4]); iv /= iv.sum()
check("risk parity diag = inverse vol", q.weights("riskparity", D)[2], iv[2], 1e-8)
C3 = np.array([[0.04, 0.006, 0.01], [0.006, 0.09, 0.012], [0.01, 0.012, 0.16]])
rc = (lambda w: w * (C3 @ w))(q.weights("riskparity", C3))
check("risk parity equal contributions", rc.max() - rc.min(), 0.0, 1e-9)
mu3 = np.array([0.06, 0.09, 0.12])
tang = np.linalg.solve(C3, mu3); tang /= tang.sum()
check("max-Sharpe = tangency (long-only interior)", q.weights("maxsharpe", C3, mu3)[1], tang[1], 1e-4)
check("Kelly f*=Σ⁻¹μ", q.weights("kelly", C3, mu3)[0], np.linalg.solve(C3, mu3)[0], 1e-10)

# ── divers / hedge / stress (values from the posts) ──
check("diversification σ=30 % ρ=.3 N=20", q.diversification(0.3, 0.3, 20)["portfolio_vol"], 0.3 * math.sqrt(0.335), 1e-12)
check("hedge ρ=.9 σs=20 σh=18", q.hedge_ratio(0.9, 0.20, 0.18)["h"], 1.0, 1e-12)
check("60/40 in 2008", q.stress({"SPY": 0.6, "TLT": 0.4}, scenario="2008_gfc_year")["portfolio_pnl"],
      0.6 * -0.37 + 0.4 * 0.34, 1e-12)
st_ = q.stress({"SPY": 0.5, "NNE": 0.5}, scenario="2008_gfc_year")
assert st_["unmapped"] == ["NNE"], "unknown name must be reported, not zeroed"
check("beta-mapped leg", q.stress({"NNE": 1.0}, scenario="2008_gfc_year", beta_map={"NNE": ("IWM", 2.0)})["portfolio_pnl"],
      2.0 * -0.34, 1e-12)
ww = q.worst_windows([0.01, -0.05, -0.05, 0.02, 0.0], window=2, k=1)
check("worst 2-day window", ww[0]["return"], 0.95 * 0.95 - 1, 1e-12)

print("\n" + ("ALL PASS" if not fails else f"FAILED: {fails}"))
sys.exit(1 if fails else 0)
