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
    """One-period VaR/CVaR as positive loss fractions."""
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
    print(json.dumps(_clean(out), ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()
