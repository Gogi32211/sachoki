"""SECTOR_SWITCH_V4 backtest (spec.json). usage: backend/.venv/bin/python research_out/sector_switch_v4/run.py → RESULT.json"""
import os, sys, json, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{ROOT}/backend")
SP = json.load(open(f"{H}/spec.json")); t0 = time.time()
def log(*a): print(f"[{time.time() - t0:6.0f}s]", *a, flush=True)
SECT = sorted(["Technology", "Financials", "Energy", "Healthcare", "Industrials", "Consumer Discretionary", "Consumer Staples", "Utilities", "Materials", "Real Estate", "Communication Services"])
ETF = pd.read_parquet(f"{H}/data/etf_closes.parquet")
from analytics import paths
from analytics.engine import Store
st = Store.get(); tid = np.asarray(st.tid).astype(np.int64); day = np.asarray(st.day).astype(np.int64)
dstr = np.asarray([str(x)[:10] for x in st.days]); ND = len(dstr)
B = pd.read_parquet(paths.BARS, columns=["sym", "close", "avg_vol_20d"])
sym = B.sym.astype(str).str.split("~").str[0].to_numpy(); c = B.close.to_numpy(np.float32); dv = (B.close * B.avg_vol_20d).to_numpy(np.float32); del B
NS = int(tid.max()) + 1
C = np.full((ND, NS), np.nan, np.float32); DV = np.full((ND, NS), np.nan, np.float32); C[day, tid] = c; DV[day, tid] = dv; del c, dv
ser_sym = pd.Series(sym).groupby(tid).last().reindex(range(NS)).fillna("").to_numpy()
smap = {}
for f in ("sector_map_delisted.json", "sector_map_ext.json", "sector_map.json"):
    m = json.load(open(f"{ROOT}/data/{f}")); smap.update({k: v for k, v in m.items() if isinstance(v, str) and v})
sec = np.array([SECT.index(smap[s]) if smap.get(s) in SECT else -1 for s in ser_sym])
mon = pd.Series(dstr).str[:7].to_numpy()
me = np.flatnonzero((mon[:-1] != mon[1:]) & (dstr[:-1] >= "2003-12-01")); me = me[me + 1 < ND]
def liquid(t):
    v = DV[t].copy(); v[~(C[t] >= 5)] = np.nan; k = np.flatnonzero(np.isfinite(v)); return k[np.argsort(-v[k])[:1000]]
IDX = np.full((ND, len(SECT)), np.nan); lvl = np.ones(len(SECT))
for i in range(len(me) - 1):
    t, tn = me[i], me[i + 1]; L = liquid(t)
    if i == 0: IDX[t] = 1.0
    R = C[t + 1:tn + 1] / C[t:tn] - 1
    for s in range(len(SECT)):
        J = L[sec[L] == s]
        r = np.zeros(tn - t) if len(J) < 5 else np.nan_to_num(np.nanmean(np.clip(R[:, J], -0.5, 0.5), axis=1))
        IDX[t + 1:tn + 1, s] = lvl[s] * np.cumprod(1 + r); lvl[s] = IDX[tn, s]
I = pd.DataFrame(IDX, index=dstr, columns=SECT).dropna(how="all"); log("sector indices", I.index[0], I.index[-1])
spy = ETF["SPY"].dropna(); spy = spy[(spy.index >= "2004-01-02") & (spy.index <= I.index[-1])]
r_spy = spy.pct_change().fillna(0) + (1.018 ** (1 / 252) - 1)               # + 1.8 %/yr dividend approximation
def breadth(span):
    e = I.ewm(span=span, adjust=False).mean(); return (I > e).sum(axis=1).reindex(spy.index).ffill()
def account(expo, cost=0.0005):
    x = expo.reindex(spy.index).ffill().fillna(1.0).shift(2).fillna(1.0)        # decided at close d → applied from the close of d+1 (return d+1→d+2)
    turn = x.diff().abs().fillna(0); r = x * r_spy - turn * cost
    return (1 + r).cumprod(), float(x.mean()), int((turn > 0).sum())
def metrics(s):
    out = {}
    for w, (lo, hi) in list(SP["windows"].items()) + [("ALL", ("2004-01-02", "2026-11-30"))]:
        x = s[(s.index >= lo) & (s.index <= hi)]
        if len(x) < 50: continue
        r = x.pct_change().dropna(); yrs = len(r) / 252
        out[w] = {"cagr": round(float((x.iloc[-1] / x.iloc[0]) ** (1 / yrs) - 1) * 100, 2), "vol": round(float(r.std() * np.sqrt(252) * 100), 1),
                  "sharpe": round(float(r.mean() / r.std() * np.sqrt(252)), 2), "maxdd": round(float((x / x.cummax() - 1).min() * 100), 1)}
    yr = s.groupby(s.index.str[:4]).last() / s.groupby(s.index.str[:4]).first() - 1; out["years"] = (yr * 100).round(1).to_dict()
    for nm, (a, b) in {"2008": ("2008-01-02", "2008-12-31"), "covid": ("2020-02-19", "2020-03-23"), "2022": ("2022-01-03", "2022-12-30")}.items():
        x = s[(s.index >= a) & (s.index <= b)]
        if len(x) > 2: out[f"crisis_{nm}"] = round(float(x.iloc[-1] / x.iloc[0] - 1) * 100, 1)
    return out
RES = {"name": SP["name"], "runs": {}, "grid": {}}
spy_eq = (1 + r_spy).cumprod(); RES["runs"]["SPY"] = metrics(spy_eq)
vol20 = spy.pct_change().rolling(20).std() * np.sqrt(252); vt = (0.16 / vol20).clip(upper=1.0).fillna(1.0)
eq, on, sw = account(vt); RES["runs"]["VOLTGT"] = metrics(eq) | {"avg_exposure": round(on * 100, 1)}
b50 = breadth(50)
main = (b50 > 2).astype(float); eq, on, sw = account(main); RES["runs"]["SWITCH_main"] = metrics(eq) | {"time_on": round(on * 100, 1), "switches": sw}
eq, on, sw = account(main * vt); RES["runs"]["SWITCH_x_VOLTGT"] = metrics(eq) | {"avg_exposure": round(on * 100, 1), "switches": sw}
for span in (50, 100):
    b = breadth(span)
    for thr in (0, 2, 4, 5):
        eq, on, sw = account((b > thr).astype(float)); m = metrics(eq)
        RES["grid"][f"EMA{span}_off_le{thr}"] = {w: m[w] for w in ("MINE", "VERIFY", "HOLDOUT", "ALL")} | {"time_on": round(on * 100, 1), "switches": sw, "crisis": {k: m.get(f"crisis_{k}") for k in ("2008", "covid", "2022")}}
for k, v in RES["runs"].items(): log(k, {w: (v[w]["cagr"], v[w]["sharpe"], v[w]["maxdd"]) for w in ("MINE", "VERIFY", "HOLDOUT", "ALL")}, {c_: v.get(f"crisis_{c_}") for c_ in ("2008", "covid", "2022")})
m, s_, v_ = RES["runs"]["SWITCH_main"], RES["runs"]["SPY"], RES["runs"]["VOLTGT"]
beat = {w: m[w]["sharpe"] > s_[w]["sharpe"] and m[w]["sharpe"] > v_[w]["sharpe"] for w in ("MINE", "VERIFY")}
RES["verdict"] = "BETTER" if all(beat.values()) else ("MIXED" if any(beat.values()) else "WORSE"); RES["beat"] = beat
RES["breadth_today"] = {"date": str(b50.index[-1]), "sectors_above_EMA50": int(b50.iloc[-1])}
json.dump(RES, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False, default=str); log("VERDICT", RES["verdict"], beat)
