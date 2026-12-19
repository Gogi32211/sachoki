#!/usr/bin/env python3
"""qcalc — deterministic trading math, local only (no external service).

Library + CLI. Every command prints one JSON object, so numbers come from code, never
from a language model's head. Run with backend/.venv/bin/python (numpy, scipy, pandas).

Commands (python qcalc.py <cmd> -h for arguments):
  bs        Black-Scholes(-Merton) price + greeks (call/put, dividend yield q)
  iv        implied volatility from a market price
  payoff    multi-leg option / stock payoff at expiry: P/L curve, breakevens, max P/L
  parity    put-call parity gap
  size      position size from equity, risk %, entry, stop (or ATR × k)
  kelly     Kelly fraction from win rate + payoff ratio, or from a returns file
  stats     performance stats of a returns / equity series (CSV / parquet / JSON list)
  var       VaR / CVaR: historical, normal, Cornish-Fisher
  lever     levered return after financing (cash at rf, borrow at rf + spread)
  dd        gain needed to recover a drawdown; drawdown from a loss streak
  sim       Monte-Carlo paths: GBM, Ornstein-Uhlenbeck, CIR, Merton jumps, Heston
  weights   portfolio weights: equal, min-variance, max-Sharpe, risk parity, Kelly
  stress    scenario P&L (1987, 2008, 2020, 2022 or custom) + worst historical windows
  hedge     minimum-variance hedge ratio ρ·σs/σh (or OLS from two series)
  divers    equal-weight portfolio vol σ·√(ρ + (1−ρ)/N)
"""
from __future__ import annotations

import argparse
import json
import math
import os
import sys

import numpy as np
from scipy import optimize, stats as st

TD = 252  # trading days per year

# ───────────────────────────── options ─────────────────────────────


def _d1d2(S, K, T, r, sigma, q=0.0):
    if T <= 0 or sigma <= 0:
        raise ValueError("T and sigma must be > 0")
    d1 = (math.log(S / K) + (r - q + 0.5 * sigma * sigma) * T) / (sigma * math.sqrt(T))
    return d1, d1 - sigma * math.sqrt(T)


def bs(S, K, T, r, sigma, q=0.0, kind="call"):
    """Black-Scholes-Merton price and greeks. T in years, rates/vol as decimals.
    theta is per calendar day, vega and rho per 1 percentage point."""
    kind = kind.lower()
    d1, d2 = _d1d2(S, K, T, r, sigma, q)
    N, n = st.norm.cdf, st.norm.pdf
    dfq, dfr = math.exp(-q * T), math.exp(-r * T)
    if kind == "call":
        price = S * dfq * N(d1) - K * dfr * N(d2)
        delta = dfq * N(d1)
        theta = (-S * dfq * n(d1) * sigma / (2 * math.sqrt(T))
                 - r * K * dfr * N(d2) + q * S * dfq * N(d1))
        rho = K * T * dfr * N(d2)
    elif kind == "put":
        price = K * dfr * N(-d2) - S * dfq * N(-d1)
        delta = -dfq * N(-d1)
        theta = (-S * dfq * n(d1) * sigma / (2 * math.sqrt(T))
                 + r * K * dfr * N(-d2) - q * S * dfq * N(-d1))
        rho = -K * T * dfr * N(-d2)
    else:
        raise ValueError("kind must be call or put")
    gamma = dfq * n(d1) / (S * sigma * math.sqrt(T))
    vega = S * dfq * n(d1) * math.sqrt(T)
    return {"price": price, "delta": delta, "gamma": gamma,
            "vega_per_1pct": vega / 100, "theta_per_day": theta / 365,
            "rho_per_1pct": rho / 100, "d1": d1, "d2": d2,
            "prob_itm_riskneutral": N(d2) if kind == "call" else N(-d2)}


def implied_vol(price, S, K, T, r, q=0.0, kind="call", lo=1e-4, hi=5.0):
    """Implied vol by Brent's method. Raises if the price is outside no-arbitrage bounds."""
    dfq, dfr = math.exp(-q * T), math.exp(-r * T)
    intrinsic = max(0.0, S * dfq - K * dfr) if kind == "call" else max(0.0, K * dfr - S * dfq)
    upper = S * dfq if kind == "call" else K * dfr
    if not (intrinsic - 1e-12 <= price < upper):
        raise ValueError(f"price {price} outside no-arbitrage bounds [{intrinsic:.4f}, {upper:.4f})")
    f = lambda s: bs(S, K, T, r, s, q, kind)["price"] - price
    return optimize.brentq(f, lo, hi, xtol=1e-10, maxiter=200)


def parity(call, put, S, K, T, r, q=0.0):
    """C − P − (S·e^{−qT} − K·e^{−rT}); ≈ 0 when parity holds."""
    gap = call - put - (S * math.exp(-q * T) - K * math.exp(-r * T))
    return {"gap": gap, "implied_forward": (call - put) * math.exp(r * T) + K}


def payoff(legs, s_min=None, s_max=None, steps=2001):
    """legs: list of dicts {type: call|put|stock, side: long|short, qty, strike, premium}
    (premium per unit paid/received; stock uses 'price' as entry). Multiplier via 'mult'
    (default 1; use 100 for US equity options). P/L at expiry over an underlying grid."""
    ks = [l.get("strike", l.get("price", 0)) for l in legs]
    ref = max(ks) if ks else 100
    s_min = 0.0 if s_min is None else s_min
    s_max = ref * 2.5 if s_max is None else s_max
    grid = np.linspace(s_min, s_max, steps)
    pl = np.zeros_like(grid)
    for l in legs:
        sgn = 1 if l.get("side", "long") == "long" else -1
        q = l.get("qty", 1) * l.get("mult", 1)
        t = l["type"]
        if t == "stock":
            pl += sgn * q * (grid - l["price"])
        else:
            intr = np.maximum(grid - l["strike"], 0) if t == "call" else np.maximum(l["strike"] - grid, 0)
            pl += sgn * q * (intr - l.get("premium", 0.0))
    sign = np.sign(pl)
    be = []
    for i in np.where(np.diff(sign) != 0)[0]:
        x0, x1, y0, y1 = grid[i], grid[i + 1], pl[i], pl[i + 1]
        be.append(float(x0 - y0 * (x1 - x0) / (y1 - y0)) if y1 != y0 else float(x0))
    slope_hi = (pl[-1] - pl[-2]) / (grid[-1] - grid[-2])
    return {"breakevens": sorted(set(round(b, 4) for b in be)),
            "max_profit": "unlimited" if slope_hi > 1e-9 else float(pl.max()),
            "max_loss": "unlimited" if slope_hi < -1e-9 else float(pl.min()),
            "pl_at": {f"{x:.2f}": float(np.interp(x, grid, pl))
                      for x in np.linspace(s_min, s_max, 11)}}


# ───────────────────────────── sizing ─────────────────────────────


def size(equity, risk_pct, entry, stop=None, atr=None, atr_mult=None, max_pos_pct=None):
    """Shares so that a stop-out loses risk_pct of equity. Stop = explicit or entry − atr×k."""
    if stop is None:
        if atr is None or atr_mult is None:
            raise ValueError("give stop, or atr and atr_mult")
        stop = entry - atr * atr_mult
    per_share = abs(entry - stop)
    if per_share <= 0:
        raise ValueError("entry and stop must differ")
    risk_cash = equity * risk_pct / 100
    shares = math.floor(risk_cash / per_share)
    capped = False
    if max_pos_pct is not None:
        cap = math.floor(equity * max_pos_pct / 100 / entry)
        if shares > cap:
            shares, capped = cap, True
    return {"shares": shares, "position_value": shares * entry,
            "position_pct_of_equity": shares * entry / equity * 100,
            "stop": stop, "risk_per_share": per_share,
            "cash_at_risk": shares * per_share, "capped_by_max_pos": capped}


def kelly(win_rate=None, payoff_ratio=None, returns=None):
    """Kelly fraction. Binary: f = p − (1−p)/b. Continuous (from returns): f = μ/σ²."""
    if returns is not None:
        r = np.asarray(returns, float)
        r = r[np.isfinite(r)]
        mu, var = r.mean(), r.var(ddof=1)
        f = mu / var if var > 0 else float("nan")
        return {"kelly": f, "half_kelly": f / 2, "mean": mu, "var": var, "n": int(r.size),
                "note": "continuous approx μ/σ²; estimation error makes full Kelly too big"}
    p, b = win_rate, payoff_ratio
    f = p - (1 - p) / b
    return {"kelly": f, "half_kelly": f / 2,
            "expectancy_R": p * b - (1 - p), "edge": "none" if f <= 0 else "positive"}


# ───────────────────────────── series stats ─────────────────────────────


def _load_series(path, col=None, kind="returns"):
    if path.endswith(".json"):
        x = np.asarray(json.load(open(path)), float)
    else:
        import pandas as pd
        df = pd.read_parquet(path) if path.endswith(".parquet") else pd.read_csv(path)
        # Order by time when a date column exists — app APIs often return newest-first,
        # and a reversed equity curve silently turns +100 % into −38 %.
        dcol = next((d for d in ("date", "d", "time", "timestamp", "Date") if d in df.columns), None)
        if dcol is not None:
            df = df.assign(_t=pd.to_datetime(df[dcol], errors="coerce")).sort_values("_t", kind="stable")
        else:
            print("qcalc: no date column — series used in file order (oldest first assumed)",
                  file=sys.stderr)
        c = col or df.select_dtypes("number").columns[-1]
        x = df[c].to_numpy(float)
    x = x[np.isfinite(x)]
    if kind == "equity":
        x = x[1:] / x[:-1] - 1
    return x


def max_drawdown(rets):
    eq = np.cumprod(1 + np.asarray(rets, float))
    peak = np.maximum.accumulate(np.concatenate([[1.0], eq]))[1:]
    dd = eq / peak - 1
    i = int(dd.argmin())
    j = int(np.argmax(eq[: i + 1] == peak[i])) if i > 0 else 0
    rec = np.where(eq[i:] >= peak[i])[0]
    return {"max_dd": float(dd.min()), "trough_idx": i, "peak_idx": j,
            "recovered_idx": int(i + rec[0]) if rec.size else None,
            "ulcer_index": float(np.sqrt(np.mean((dd * 100) ** 2)))}


def var_cvar(rets, alpha=0.05, method="historical"):
    """One-period VaR/CVaR as positive loss fractions. alpha = tail probability (0.05);
    a confidence level like 0.95 is converted to its tail (1 - alpha) with a note on stderr."""
    if alpha > 0.5:
        print(f"note: alpha {alpha} read as confidence level -> tail {1 - alpha:.4g}", file=sys.stderr)
        alpha = 1 - alpha
    r = np.asarray(rets, float)
    r = r[np.isfinite(r)]
    mu, sd = r.mean(), r.std(ddof=1)
    if method == "historical":
        q = np.quantile(r, alpha)
        cvar = -r[r <= q].mean()
    elif method == "normal":
        z = st.norm.ppf(alpha)
        q = mu + z * sd
        cvar = -(mu - sd * st.norm.pdf(z) / alpha)
    elif method == "cornish-fisher":
        z = st.norm.ppf(alpha)
        s, k = st.skew(r), st.kurtosis(r)  # excess kurtosis
        zc = z + (z**2 - 1) * s / 6 + (z**3 - 3 * z) * k / 24 - (2 * z**3 - 5 * z) * s**2 / 36
        q = mu + zc * sd
        cvar = -r[r <= q].mean() if (r <= q).any() else float("nan")
    else:
        raise ValueError("method: historical | normal | cornish-fisher")
    return {"method": method, "alpha": alpha, "VaR": float(-q), "CVaR": float(cvar), "n": int(r.size)}


def perf_stats(rets, bench=None, rf_annual=0.0, periods=TD, n_trials=None, trial_srs=None):
    r = np.asarray(rets, float)
    r = r[np.isfinite(r)]
    n = r.size
    rf = (1 + rf_annual) ** (1 / periods) - 1
    ex = r - rf
    growth = float(np.prod(1 + r))
    years = n / periods
    cagr = growth ** (1 / years) - 1 if years > 0 and growth > 0 else float("nan")
    vol = r.std(ddof=1) * math.sqrt(periods)
    sharpe = ex.mean() / ex.std(ddof=1) * math.sqrt(periods) if ex.std(ddof=1) > 0 else float("nan")
    down = np.minimum(ex, 0)
    dsd = math.sqrt((down**2).mean()) * math.sqrt(periods)
    sortino = ex.mean() * periods / dsd if dsd > 0 else float("nan")
    mdd = max_drawdown(r)
    out = {"n": n, "years": years, "total_return": growth - 1, "cagr": cagr, "vol": vol,
           "sharpe": sharpe, "sortino": sortino,
           "calmar": cagr / abs(mdd["max_dd"]) if mdd["max_dd"] < 0 else float("nan"),
           "max_dd": mdd["max_dd"], "ulcer_index": mdd["ulcer_index"],
           "hit_rate": float((r > 0).mean()), "skew": float(st.skew(r)),
           "excess_kurtosis": float(st.kurtosis(r)),
           "best": float(r.max()), "worst": float(r.min())}
    # Probabilistic / deflated Sharpe from the project's own module (same formulas as the studies)
    try:
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "../../../../backend"))
        import overfit_stats as ofs
        out["psr_vs_0"] = float(ofs.psr(ex))
        if trial_srs is not None:
            out["dsr"] = ofs.dsr(ex, trial_srs, n_trials)
    except Exception as e:  # pragma: no cover
        out["psr_note"] = f"overfit_stats unavailable: {e}"
    if bench is not None:
        b = np.asarray(bench, float)[: n]
        m = np.isfinite(b)
        rr, bb = r[m], b[m]
        cov = np.cov(rr, bb, ddof=1)
        beta = cov[0, 1] / cov[1, 1]
        alpha_d = (rr - rf).mean() - beta * (bb - rf).mean()
        act = rr - bb
        te = act.std(ddof=1) * math.sqrt(periods)
        bg = float(np.prod(1 + bb))
        out.update({"beta": beta, "alpha_annual": alpha_d * periods,
                    "corr": float(np.corrcoef(rr, bb)[0, 1]),
                    "tracking_error": te,
                    "information_ratio": act.mean() * periods / te if te > 0 else float("nan"),
                    "bench_cagr": bg ** (1 / years) - 1 if bg > 0 else float("nan"),
                    "excess_cagr": cagr - (bg ** (1 / years) - 1) if bg > 0 else float("nan"),
                    "bench_max_dd": max_drawdown(bb)["max_dd"]})
    return out


# ───────────────────────────── stochastic simulation ─────────────────────────────


def simulate(process, T=1.0, steps=252, n_paths=20000, seed=20261124, **p):
    """Monte-Carlo paths of a stochastic process. Returns array (n_paths, steps+1).
    gbm:    dS = μS dt + σS dW                           (x0, mu, sigma)
    ou:     dX = κ(θ − X)dt + σ dW   (exact discretisation) (x0, kappa, theta, sigma)
    cir:    dr = κ(θ − r)dt + σ√r dW (full truncation)   (x0, kappa, theta, sigma)
    merton: GBM + Poisson(λ) jumps, log-jump ~ N(mj, sj); drift compensated so E[S_T]=S0·e^{μT}
            (x0, mu, sigma, lam, mj, sj)
    heston: dS = μS dt + √V S dW¹, dV = κ(θ−V)dt + ξ√V dW², corr ρ (full truncation)
            (x0, mu, v0, kappa, theta, xi, rho)"""
    rng = np.random.default_rng(seed)
    dt = T / steps
    X = np.empty((n_paths, steps + 1))
    X[:, 0] = p["x0"]
    Z = rng.standard_normal((n_paths, steps))
    if process == "gbm":
        inc = (p["mu"] - 0.5 * p["sigma"] ** 2) * dt + p["sigma"] * math.sqrt(dt) * Z
        X[:, 1:] = p["x0"] * np.exp(np.cumsum(inc, axis=1))
    elif process == "ou":
        k, th, s = p["kappa"], p["theta"], p["sigma"]
        a = math.exp(-k * dt)
        sd = s * math.sqrt((1 - a * a) / (2 * k))
        for t in range(steps):
            X[:, t + 1] = th + (X[:, t] - th) * a + sd * Z[:, t]
    elif process == "cir":
        k, th, s = p["kappa"], p["theta"], p["sigma"]
        for t in range(steps):
            x = np.maximum(X[:, t], 0)
            X[:, t + 1] = X[:, t] + k * (th - x) * dt + s * np.sqrt(x * dt) * Z[:, t]
        X = np.maximum(X, 0)
    elif process == "merton":
        mu, s, lam, mj, sj = p["mu"], p["sigma"], p["lam"], p["mj"], p["sj"]
        kbar = math.exp(mj + 0.5 * sj * sj) - 1
        N = rng.poisson(lam * dt, (n_paths, steps))
        J = N * mj + np.sqrt(N) * sj * rng.standard_normal((n_paths, steps))
        inc = (mu - lam * kbar - 0.5 * s * s) * dt + s * math.sqrt(dt) * Z + J
        X[:, 1:] = p["x0"] * np.exp(np.cumsum(inc, axis=1))
    elif process == "heston":
        mu, k, th, xi, rho = p["mu"], p["kappa"], p["theta"], p["xi"], p["rho"]
        Z2 = rho * Z + math.sqrt(1 - rho * rho) * rng.standard_normal((n_paths, steps))
        V = np.full(n_paths, float(p["v0"]))
        lnS = np.full(n_paths, math.log(p["x0"]))
        for t in range(steps):
            vp = np.maximum(V, 0)
            lnS = lnS + (mu - 0.5 * vp) * dt + np.sqrt(vp * dt) * Z[:, t]
            V = V + k * (th - vp) * dt + xi * np.sqrt(vp * dt) * Z2[:, t]
            X[:, t + 1] = np.exp(lnS)
    else:
        raise ValueError("process: gbm | ou | cir | merton | heston")
    return X


def sim_summary(X, barrier_down=None, barrier_up=None, target=None):
    """Distribution of the terminal value + path-touch probabilities."""
    x0, xT = X[:, 0].mean(), X[:, -1]
    out = {"n_paths": int(X.shape[0]), "x0": float(x0), "mean_T": float(xT.mean()),
           "sd_T": float(xT.std(ddof=1)),
           "quantiles_T": {f"p{int(q*100):02d}": float(np.quantile(xT, q))
                           for q in (0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99)},
           "p_up_at_T": float((xT > x0).mean())}
    if barrier_down is not None:
        out["p_touch_down"] = float((X.min(axis=1) <= barrier_down).mean())
    if barrier_up is not None:
        out["p_touch_up"] = float((X.max(axis=1) >= barrier_up).mean())
    if target is not None:
        out["p_end_above_target"] = float((xT >= target).mean())
    return out


# ───────────────────────────── portfolio weights ─────────────────────────────


def _cov_mu(rets, periods=TD):
    R = np.asarray(rets, float)
    R = R[np.all(np.isfinite(R), axis=1)]
    return np.cov(R, rowvar=False, ddof=1) * periods, R.mean(axis=0) * periods


def weights(method, cov, mu=None, rf=0.0, long_only=True):
    """Portfolio weights summing to 1. method: equal | minvar | maxsharpe | riskparity | kelly.
    cov / mu annualised. kelly returns the unnormalised growth-optimal f* = Σ⁻¹(μ − rf)."""
    S = np.asarray(cov, float)
    n = S.shape[0]
    if method == "equal":
        return np.full(n, 1 / n)
    if method == "kelly":
        return np.linalg.solve(S, np.asarray(mu, float) - rf)
    if method == "riskparity":
        w = 1 / np.sqrt(np.diag(S))
        w /= w.sum()
        for _ in range(10_000):  # multiplicative fixed point: equal risk contributions
            rc = w * (S @ w)
            w_new = w * (rc.mean() / rc) ** 0.5
            w_new /= w_new.sum()
            if np.max(np.abs(w_new - w)) < 1e-12:
                w = w_new
                break
            w = w_new
        return w
    bounds = [(0, 1)] * n if long_only else [(-1, 2)] * n
    cons = ({"type": "eq", "fun": lambda w: w.sum() - 1},)
    if method == "minvar":
        f = lambda w: w @ S @ w
    elif method == "maxsharpe":
        m = np.asarray(mu, float) - rf
        f = lambda w: -(w @ m) / math.sqrt(max(w @ S @ w, 1e-18))
    else:
        raise ValueError("method: equal | minvar | maxsharpe | riskparity | kelly")
    res = optimize.minimize(f, np.full(n, 1 / n), method="SLSQP", bounds=bounds,
                            constraints=cons, options={"ftol": 1e-14, "maxiter": 1000})
    return res.x


def portfolio_report(w, cov, mu=None, names=None):
    S = np.asarray(cov, float)
    w = np.asarray(w, float)
    vol = math.sqrt(w @ S @ w)
    rc = w * (S @ w) / (vol * vol) if vol > 0 else w * 0
    names = names or [f"a{i}" for i in range(len(w))]
    out = {"weights": dict(zip(names, map(float, w))), "vol": vol,
           "risk_share": dict(zip(names, map(float, rc)))}
    if mu is not None:
        out["exp_return"] = float(w @ np.asarray(mu, float))
    return out


def diversification(sigma, rho, n):
    """Vol of an equal-weight portfolio of n assets with equal vol σ and pairwise corr ρ."""
    return {"portfolio_vol": sigma * math.sqrt(rho + (1 - rho) / n),
            "floor_as_n_inf": sigma * math.sqrt(rho)}


def hedge_ratio(rho=None, sigma_s=None, sigma_h=None, s_rets=None, h_rets=None):
    """Minimum-variance hedge h* = ρ·σ_s/σ_h (or OLS beta of s on h from two return series)."""
    if s_rets is not None:
        s, h = np.asarray(s_rets, float), np.asarray(h_rets, float)
        m = np.isfinite(s) & np.isfinite(h)
        s, h = s[m], h[m]
        c = np.cov(s, h, ddof=1)
        hr = c[0, 1] / c[1, 1]
        rho = c[0, 1] / math.sqrt(c[0, 0] * c[1, 1])
        return {"h": hr, "rho": rho, "variance_reduction": rho * rho, "n": int(s.size)}
    return {"h": rho * sigma_s / sigma_h, "variance_reduction": rho * rho}


# ───────────────────────────── stress test ─────────────────────────────

# Approximate total-return shocks per scenario (asset-class proxies; documented, editable).
SCENARIOS = {
    "1987_crash_day": {"SPY": -0.205, "QQQ": -0.20, "IWM": -0.20, "TLT": 0.02, "GLD": 0.0, "CASH": 0.0},
    "2008_gfc_year": {"SPY": -0.37, "QQQ": -0.42, "IWM": -0.34, "TLT": 0.34, "GLD": 0.05, "CASH": 0.02},
    "2020_covid_feb19_mar23": {"SPY": -0.34, "QQQ": -0.28, "IWM": -0.41, "TLT": 0.15, "GLD": -0.04, "CASH": 0.0},
    "2022_rate_shock_year": {"SPY": -0.18, "QQQ": -0.33, "IWM": -0.20, "TLT": -0.31, "GLD": 0.0, "CASH": 0.015},
}


def stress(weights_map, shocks=None, scenario=None, beta_map=None):
    """Shock P&L = Σ wᵢ·shockᵢ. Unknown names are mapped through beta_map {name: (proxy, beta)}
    (e.g. {"NNE": ("IWM", 2.0)}); otherwise they are reported as unmapped, never silently 0."""
    sc = shocks if shocks is not None else SCENARIOS[scenario]
    pnl, rows, unmapped = 0.0, {}, []
    for name, w in weights_map.items():
        if name in sc:
            s = sc[name]
        elif beta_map and name in beta_map:
            proxy, b = beta_map[name]
            s = b * sc[proxy]
        else:
            unmapped.append(name)
            continue
        rows[name] = {"weight": w, "shock": s, "pnl": w * s}
        pnl += w * s
    return {"scenario": scenario or "custom", "portfolio_pnl": pnl, "legs": rows,
            "unmapped": unmapped}


def worst_windows(rets, window=1, k=5, dates=None):
    """Historical replay on the series itself: the k worst `window`-period compounded returns."""
    r = np.asarray(rets, float)
    lr = np.log1p(r)
    roll = np.convolve(lr, np.ones(window), "valid")
    idx = np.argsort(roll)[:k]
    return [{"end": (str(dates[i + window - 1]) if dates is not None else int(i + window - 1)),
             "return": float(np.expm1(roll[i]))} for i in idx]


# ───────────────────────────── misc ─────────────────────────────


def lever(asset_return, weight, rf=0.0, spread=0.01, years=1.0):
    """Return of holding `weight` × asset, cash (1−w) earns rf, borrowed (w−1) pays rf+spread."""
    fin = (1 - weight) * rf if weight <= 1 else -(weight - 1) * (rf + spread)
    per_year = weight * asset_return + fin
    return {"levered_return": per_year, "financing": fin,
            "over_years": (1 + per_year) ** years - 1 if years != 1 else per_year}


def dd_math(drawdown=None, loss_per_trade=None, streak=None):
    out = {}
    if drawdown is not None:
        out["gain_to_recover"] = 1 / (1 - drawdown) - 1
    if loss_per_trade is not None and streak is not None:
        out["drawdown_after_streak"] = 1 - (1 - loss_per_trade) ** streak
    return out


# ───────────────────────────── CLI ─────────────────────────────


def _clean(o):
    if isinstance(o, dict):
        return {k: _clean(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [_clean(v) for v in o]
    if isinstance(o, (np.floating, float)):
        f = float(o)
        return None if not math.isfinite(f) else round(f, 10)
    if isinstance(o, np.integer):
        return int(o)
    return o


def main(argv=None):
    ap = argparse.ArgumentParser(prog="qcalc", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sp = ap.add_subparsers(dest="cmd", required=True)

    def opt(p):
        p.add_argument("--S", type=float, required=True, help="spot")
        p.add_argument("--K", type=float, required=True, help="strike")
        p.add_argument("--T", type=float, help="years to expiry")
        p.add_argument("--days", type=float, help="calendar days to expiry (alt. to --T)")
        p.add_argument("--r", type=float, default=0.0, help="risk-free, decimal")
        p.add_argument("--q", type=float, default=0.0, help="dividend yield, decimal")
        p.add_argument("--type", default="call", choices=["call", "put"])

    p = sp.add_parser("bs"); opt(p); p.add_argument("--sigma", type=float, required=True)
    p = sp.add_parser("iv"); opt(p); p.add_argument("--price", type=float, required=True)
    p = sp.add_parser("parity")
    for a in ("call", "put", "S", "K", "T"):
        p.add_argument(f"--{a}", type=float, required=True)
    p.add_argument("--r", type=float, default=0.0); p.add_argument("--q", type=float, default=0.0)
    p = sp.add_parser("payoff"); p.add_argument("--legs", required=True, help="JSON list of legs")
    p.add_argument("--min", type=float); p.add_argument("--max", type=float)
    p = sp.add_parser("size")
    for a in ("equity", "risk-pct", "entry"):
        p.add_argument(f"--{a}", type=float, required=True)
    for a in ("stop", "atr", "atr-mult", "max-pos-pct"):
        p.add_argument(f"--{a}", type=float)
    p = sp.add_parser("kelly"); p.add_argument("--win-rate", type=float)
    p.add_argument("--payoff", type=float); p.add_argument("--file"); p.add_argument("--col")
    for name in ("stats", "var"):
        p = sp.add_parser(name); p.add_argument("--file", required=True); p.add_argument("--col")
        p.add_argument("--kind", default="returns", choices=["returns", "equity"])
        p.add_argument("--periods", type=int, default=TD)
    sp.choices["stats"].add_argument("--bench", help="benchmark file (same kind)")
    sp.choices["stats"].add_argument("--bench-col")
    sp.choices["stats"].add_argument("--rf", type=float, default=0.0, help="annual rf, decimal")
    sp.choices["var"].add_argument("--alpha", type=float, default=0.05)
    sp.choices["var"].add_argument("--method", default="all",
                                   choices=["all", "historical", "normal", "cornish-fisher"])
    p = sp.add_parser("lever")
    p.add_argument("--asset-return", type=float, required=True)
    p.add_argument("--weight", type=float, required=True)
    p.add_argument("--rf", type=float, default=0.0); p.add_argument("--spread", type=float, default=0.01)
    p.add_argument("--years", type=float, default=1.0)
    p = sp.add_parser("dd"); p.add_argument("--drawdown", type=float)
    p.add_argument("--loss", type=float); p.add_argument("--streak", type=int)

    p = sp.add_parser("sim", help="Monte-Carlo: gbm | ou | cir | merton | heston")
    p.add_argument("--process", required=True, choices=["gbm", "ou", "cir", "merton", "heston"])
    p.add_argument("--x0", type=float, required=True)
    p.add_argument("--T", type=float, help="years"); p.add_argument("--days", type=float, help="trading days")
    p.add_argument("--steps", type=int); p.add_argument("--paths", type=int, default=20000)
    p.add_argument("--seed", type=int, default=20261124)
    for a_ in ("mu", "sigma", "kappa", "theta", "lam", "mj", "sj", "v0", "xi", "rho"):
        p.add_argument(f"--{a_}", type=float)
    p.add_argument("--from-file", help="fit mu/sigma (gbm) from a price file: annualised log-return stats")
    p.add_argument("--col"); p.add_argument("--lookback", type=int, default=252)
    p.add_argument("--barrier-down", type=float); p.add_argument("--barrier-up", type=float)
    p.add_argument("--target", type=float)
    p = sp.add_parser("weights", help="equal | minvar | maxsharpe | riskparity | kelly")
    p.add_argument("--method", default="all",
                   choices=["all", "equal", "minvar", "maxsharpe", "riskparity", "kelly"])
    p.add_argument("--file", help="wide file: one return column per asset (or --kind equity)")
    p.add_argument("--kind", default="returns", choices=["returns", "equity"])
    p.add_argument("--cov", help="JSON annualised covariance matrix"); p.add_argument("--mu", help="JSON annual means")
    p.add_argument("--names", help="comma list"); p.add_argument("--rf", type=float, default=0.0)
    p.add_argument("--allow-short", action="store_true")
    p = sp.add_parser("stress", help="scenario P&L: " + ", ".join(SCENARIOS))
    p.add_argument("--weights", required=True, help='JSON {name: weight}, e.g. {"SPY":0.6,"TLT":0.4}')
    p.add_argument("--scenario", default="all", choices=["all", *SCENARIOS])
    p.add_argument("--shocks", help="JSON {name: shock} custom scenario")
    p.add_argument("--beta", help='JSON {name: [proxy, beta]} for names not in the scenario')
    p.add_argument("--file", help="also replay the worst windows of this equity/returns file")
    p.add_argument("--col"); p.add_argument("--kind", default="returns", choices=["returns", "equity"])
    p.add_argument("--window", type=int, default=1)
    p = sp.add_parser("hedge", help="min-variance hedge ratio h = ρ·σs/σh")
    p.add_argument("--rho", type=float); p.add_argument("--sigma-s", type=float); p.add_argument("--sigma-h", type=float)
    p.add_argument("--file-s"); p.add_argument("--file-h"); p.add_argument("--col-s"); p.add_argument("--col-h")
    p.add_argument("--kind", default="returns", choices=["returns", "equity"])
    p = sp.add_parser("divers", help="equal-weight vol for N assets, vol σ, corr ρ")
    p.add_argument("--sigma", type=float, required=True); p.add_argument("--rho", type=float, required=True)
    p.add_argument("--n", type=int, required=True)

    a = ap.parse_args(argv)
    T = getattr(a, "T", None)
    if a.cmd in ("bs", "iv"):
        if T is None:
            if a.days is None:
                ap.error("give --T or --days")
            T = a.days / 365
    if a.cmd == "bs":
        out = bs(a.S, a.K, T, a.r, a.sigma, a.q, a.type)
    elif a.cmd == "iv":
        v = implied_vol(a.price, a.S, a.K, T, a.r, a.q, a.type)
        out = {"implied_vol": v, **{k: g for k, g in bs(a.S, a.K, T, a.r, v, a.q, a.type).items()
                                    if k != "price"}}
    elif a.cmd == "parity":
        out = parity(a.call, a.put, a.S, a.K, a.T, a.r, a.q)
    elif a.cmd == "payoff":
        out = payoff(json.loads(a.legs), a.min, a.max)
    elif a.cmd == "size":
        out = size(a.equity, a.risk_pct, a.entry, a.stop, a.atr, a.atr_mult, a.max_pos_pct)
    elif a.cmd == "kelly":
        out = kelly(returns=_load_series(a.file, a.col)) if a.file else kelly(a.win_rate, a.payoff)
    elif a.cmd == "stats":
        r = _load_series(a.file, a.col, a.kind)
        b = _load_series(a.bench, a.bench_col, a.kind) if a.bench else None
        out = perf_stats(r, b, a.rf, a.periods)
    elif a.cmd == "var":
        r = _load_series(a.file, a.col, a.kind)
        ms = ["historical", "normal", "cornish-fisher"] if a.method == "all" else [a.method]
        out = {m: var_cvar(r, a.alpha, m) for m in ms}
    elif a.cmd == "lever":
        out = lever(a.asset_return, a.weight, a.rf, a.spread, a.years)
    elif a.cmd == "dd":
        out = dd_math(a.drawdown, a.loss, a.streak)
    elif a.cmd == "sim":
        T = a.T if a.T is not None else (a.days / TD if a.days else 1.0)
        steps = a.steps or max(1, int(round(T * TD)))
        pr = {k: getattr(a, k) for k in ("mu", "sigma", "kappa", "theta", "lam", "mj", "sj", "v0", "xi", "rho")
              if getattr(a, k) is not None}
        fit = None
        if a.from_file:
            lr = np.log1p(_load_series(a.from_file, a.col, "equity"))[-a.lookback:]
            sig = lr.std(ddof=1) * math.sqrt(TD)
            pr.setdefault("sigma", sig)
            pr.setdefault("mu", lr.mean() * TD + 0.5 * sig * sig)
            fit = {"sigma_fit": sig, "mu_fit": pr["mu"], "lookback": int(lr.size)}
        X = simulate(a.process, T, steps, a.paths, a.seed, x0=a.x0, **pr)
        out = {"process": a.process, "T_years": T, "steps": steps, "params": pr,
               **sim_summary(X, a.barrier_down, a.barrier_up, a.target)}
        if fit:
            out["fit"] = fit
        out["note"] = "model distribution under the stated parameters, not a forecast"
    elif a.cmd == "weights":
        names = a.names.split(",") if a.names else None
        if a.file:
            import pandas as pd
            df = pd.read_parquet(a.file) if a.file.endswith(".parquet") else pd.read_csv(a.file)
            dcol = next((d for d in ("date", "d", "time", "Date") if d in df.columns), None)
            if dcol:
                df = df.sort_values(dcol)
            num = df.select_dtypes("number")
            if names:
                num = num[names]
            R = num.to_numpy(float)
            if a.kind == "equity":
                R = R[1:] / R[:-1] - 1
            cov, mu = _cov_mu(R)
            names = list(num.columns)
        else:
            cov = np.asarray(json.loads(a.cov), float)
            mu = np.asarray(json.loads(a.mu), float) if a.mu else None
        ms = ["equal", "minvar", "riskparity"] + (["maxsharpe", "kelly"] if mu is not None else []) \
            if a.method == "all" else [a.method]
        out = {}
        for m in ms:
            w = weights(m, cov, mu, a.rf, long_only=not a.allow_short)
            out[m] = portfolio_report(w, cov, mu, names)
            if m == "kelly":
                out[m]["note"] = "unnormalised f* (sum = gross leverage); half-Kelly = f*/2"
    elif a.cmd == "stress":
        wm = json.loads(a.weights)
        bm = {k: tuple(v) for k, v in json.loads(a.beta).items()} if a.beta else None
        if a.shocks:
            out = {"custom": stress(wm, json.loads(a.shocks), None, bm)}
        else:
            scs = list(SCENARIOS) if a.scenario == "all" else [a.scenario]
            out = {s_: stress(wm, None, s_, bm) for s_ in scs}
        out["note"] = "scenario shocks are approximate asset-class total returns; edit SCENARIOS to refine"
        if a.file:
            out["worst_windows"] = worst_windows(_load_series(a.file, a.col, a.kind), a.window)
    elif a.cmd == "hedge":
        if a.file_s:
            out = hedge_ratio(s_rets=_load_series(a.file_s, a.col_s, a.kind),
                              h_rets=_load_series(a.file_h, a.col_h, a.kind))
        else:
            out = hedge_ratio(a.rho, a.sigma_s, a.sigma_h)
    elif a.cmd == "divers":
        out = diversification(a.sigma, a.rho, a.n)
    print(json.dumps(_clean(out), ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
