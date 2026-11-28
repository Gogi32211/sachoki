"""VOLTGT_SPY_V1 — sealed run. usage (repo root): backend/.venv/bin/python research_out/voltgt_spy_v1/run.py <seal16> > research_out/voltgt_spy_v1/run.out"""
import os, sys, json, glob, gzip, hashlib
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]
px = {}
for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
    for r in json.load(gzip.open(p)):
        if r["T"] == "SPY":
            px[os.path.basename(p)[:10]] = float(r["c"]); break
spy = pd.Series(px).sort_index()
dv = pd.read_parquet(f"{RO}/e1_account_v1/data/spy_div.parquet").groupby("ex_dividend_date").cash_amount.sum()
dv.index = dv.index.astype(str).str[:10]
div = dv.reindex(spy.index).fillna(0.0)
print("SPY sessions", len(spy), spy.index[0], spy.index[-1], "| dividends", len(dv), "not on a session:", int((~dv.index.isin(spy.index)).sum()))
r = (spy + div) / spy.shift(1) - 1                                   # total-return daily
ema = spy.ewm(span=200, adjust=False).mean()


def managed(target=0.16, look=20, monthly=False, ema_rule=False):
    sig = r.rolling(look, min_periods=look).std() * np.sqrt(252)
    w = (target / sig).clip(upper=1.0).shift(1)                     # decided on the close of t−1
    if ema_rule:
        w = pd.Series(np.where((spy < ema).shift(1).fillna(False), 0.5, 1.0), index=r.index)
    if monthly:
        m = pd.Series(r.index.str[:7], index=r.index); last = m != m.shift(-1)
        w = w.where(last.shift(1).fillna(True)).ffill()               # weight reset on the first session after a month end
    w = w.fillna(1.0)
    cost = 0.0002 * w.diff().abs().fillna(0.0)
    return w * r - cost, w


def stats(x):
    x = x.dropna(); v = (1 + x).cumprod(); yrs = len(x) / 252
    return {"sharpe": float(x.mean() / x.std() * np.sqrt(252)), "cagr": float((v.iloc[-1] ** (1 / yrs) - 1) * 100),
            "maxdd": float((v / v.cummax() - 1).min() * 100), "vol": float(x.std() * np.sqrt(252) * 100)}


def cut(x, lo, hi):
    return x[(x.index >= lo) & (x.index <= hi)]


def sharpe_diff_bound(a, b, nb=5000, mb=20, seed=20261124):
    a, b = a.to_numpy(), b.to_numpy(); n = len(a); rng = np.random.default_rng(seed); out = np.empty(nb)
    for k in range(nb):
        ix = np.empty(n, np.int64); i = 0
        while i < n:
            s = rng.integers(n); L = rng.geometric(1 / mb); m = min(L, n - i); ix[i:i + m] = (s + np.arange(m)) % n; i += m
        aa, bb = a[ix], b[ix]
        out[k] = aa.mean() / aa.std() * np.sqrt(252) - bb.mean() / bb.std() * np.sqrt(252)
    return float(np.percentile(out, 100 * ALPHA))


VT, W = managed()
res = {"seal": SEAL, "windows": {}}
for w, (lo, hi) in WIN.items():
    a, s = cut(VT, lo, hi), cut(r, lo, hi); wbar = float(cut(W, lo, hi).mean())
    c = s * wbar
    res["windows"][w] = {"VT": stats(a), "SPY_TR": stats(s), "CONST": stats(c), "avg_weight": round(wbar, 3),
                         "d_sharpe": round(stats(a)["sharpe"] - stats(s)["sharpe"], 3),
                         "dd_vs_const_pp": round(stats(a)["maxdd"] - stats(c)["maxdd"], 2),
                         "turnover_per_yr": round(float(cut(W, lo, hi).diff().abs().sum() / (len(a) / 252)), 2)}
m, v = res["windows"]["MINE"], res["windows"]["VERIFY"]
both = cut(VT, "2004-01-02", "2021-12-31"); bs = cut(r, "2004-01-02", "2021-12-31")
lb = sharpe_diff_bound(both.dropna(), bs.reindex(both.dropna().index))
stop = m["d_sharpe"] < 0.05
h1 = (not stop) and m["d_sharpe"] >= 0.05 and v["d_sharpe"] >= 0.05 and lb > 0
h2 = (not stop) and m["dd_vs_const_pp"] >= 10 and v["dd_vs_const_pp"] >= 10
res["H1"] = {"d_sharpe": {"MINE": m["d_sharpe"], "VERIFY": v["d_sharpe"]}, "bound_2004_21": round(lb, 3),
             "VERDICT": "STOP (first test)" if stop else ("SUPPORTED" if h1 else "NULL")}
res["H2"] = {"dd_vs_const_pp": {"MINE": m["dd_vs_const_pp"], "VERIFY": v["dd_vs_const_pp"]},
             "VERDICT": "STOP (first test)" if stop else ("SUPPORTED" if h2 else "NULL")}
yr = lambda x, y: float((1 + cut(x, f"{y}-01-01", f"{y}-12-31")).prod() * 100 - 100)
res["years"] = {y: {"VT": round(yr(VT, y), 1), "SPY_TR": round(yr(r, y), 1)} for y in ("2008", "2020", "2022")}
var = {}
for nm, kw in (("target 12 %", {"target": 0.12}), ("target 20 %", {"target": 0.20}), ("60-day vol", {"look": 60}),
               ("monthly rebalance", {"monthly": True}), ("SPY<EMA200 → 50 %", {"ema_rule": True})):
    x, _ = managed(**kw)
    var[nm] = {w: {k: round(val, 3) for k, val in stats(cut(x, lo, hi)).items()} for w, (lo, hi) in WIN.items()}
res["variants"] = var
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str)
for w, x in res["windows"].items():
    print(w, "VT", {k: round(val, 3) for k, val in x["VT"].items()}, "| SPY_TR", {k: round(val, 3) for k, val in x["SPY_TR"].items()},
          "| CONST", {k: round(val, 3) for k, val in x["CONST"].items()}, "| avg w", x["avg_weight"], "| dSharpe", x["d_sharpe"], "| DD vs const", x["dd_vs_const_pp"], "| turnover/yr", x["turnover_per_yr"])
print("H1", res["H1"]); print("H2", res["H2"]); print("years", res["years"])
for nm, v_ in var.items():
    print(nm, {w: (v_[w]["sharpe"], v_[w]["cagr"], v_[w]["maxdd"]) for w in v_})
