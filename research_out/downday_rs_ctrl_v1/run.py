"""DOWNDAY_RS_CTRL_V1 — DESCRIPTIVE control (user 2026-12-01 "ki, gaakete") for the post-hoc TV_IDEAS_V1 finding: stocks up ≥ 0.5 % on a
market-down day (SPY & IWM ≤ −0.3 %) lag over 20 days. Is it more than the generic 1-day reversal?
x1 = ret1 − same-day mean ret1 of eligible bars (the stock's 1-day market-excess). Event residual = M20(event) − mean M20 of bars on
NON-down days in the same cell: x1 bin (1-pp bins, clipped ±10) × price band (C:band) × ATR quintile (C:atrq), same universe + period.
Also: heavy volume (volZ50 ≥ 1.1) subset, and the same control applied to non-RS down-day bars for reference."""
import os, sys, json
import numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
import duckdb
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days); yr = st.year[day]
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["open", "close", "volume", "avg_vol_20d"])
o, c, v, av = (Bx[k].to_numpy(float) for k in ("open", "close", "volume", "avg_vol_20d")); del Bx
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
def dm(x, base):
    ok = base & np.isfinite(x); n = np.bincount(day[ok], minlength=nd); s = np.bincount(day[ok], x[ok], minlength=nd)
    return x - np.divide(s, n, out=np.full(nd, np.nan), where=n > 0)[day]
samep = np.r_[False, tid[1:] == tid[:-1]]
with np.errstate(all="ignore"):
    ret1 = (c / np.r_[np.nan, c[:-1]] - 1) * 100
ret1[~samep | ~np.isfinite(ret1)] = np.nan
R = {h: fwd(o, c, tid, h) for h in (5, 10, 20)}
U_all = elig & np.isfinite(R[20]) & np.isfinite(ret1)
M = {h: dm(R[h], U_all) for h in R}; x1 = dm(ret1, U_all)
lv = pd.Series(np.log1p(v)); gv = lv.groupby(tid)
volZ = ((lv - gv.transform(lambda s: s.rolling(50, min_periods=50).mean())) / gv.transform(lambda s: s.rolling(50, min_periods=50).std())).to_numpy()
def etf(t):
    S1 = pd.read_parquet(f"/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/1h/ETF_{t}.parquet", columns=["date", "close"])
    S1["d"] = S1.date.astype(str).str[:10]; S1 = S1.groupby("d", as_index=False).close.last()
    con = duckdb.connect(paths.PROD_DB, read_only=True)
    S2 = con.execute(f"SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='{t}' ORDER BY date").fetchdf(); con.close()
    S = pd.concat([S1, S2[S2.d > S1.d.max()]]).sort_values("d").set_index("d").close
    return (S.pct_change() * 100).reindex(pd.Index(st.days)).to_numpy()
spy, iwm = etf("SPY"), etf("IWM"); MD = ((spy <= -0.3) & (iwm <= -0.3))[day]
RS = MD & (ret1 >= 0.5); RSp = RS & (volZ >= 1.1); DN = MD & ~RS
band = np.asarray(st.dense_arr("C:band")).astype(int); atrq = np.asarray(st.dense_arr("C:atrq")).astype(int)
xb = np.clip(np.floor(x1), -10, 10); xb = np.where(np.isfinite(xb), xb + 10, -1).astype(int)
CELL = xb * 100 + band * 10 + atrq
rk = pd.Series(c * av).where(U_all).groupby(day).rank(ascending=False, method="first").to_numpy(); U_liq = U_all & (rk <= 500)
PER = {"2004-12": (yr >= 2004) & (yr <= 2012), "2013-21": (yr >= 2013) & (yr <= 2021), "2022-26": yr >= 2022}
res = {"name": "DOWNDAY_RS_CTRL_V1", "status": "DESCRIPTIVE (post-hoc finding control)", "cells": {}}
for un, U in (("liquid500", U_liq), ("all", U_all)):
    for pn, P in PER.items():
        ctrl = U & P & ~MD
        for gname, G in (("RS", RS), ("RS+ heavy vol", RSp), ("down-day non-RS", DN)):
            a = np.flatnonzero(U & P & G); out = {"n": int(len(a)), "days": int(len(np.unique(day[a]))), "x1_mean": round(float(np.nanmean(x1[a])), 2)}
            for h in (5, 10, 20):
                cm = pd.Series(M[h][ctrl]).groupby(CELL[ctrl]).mean(); mu = cm.reindex(CELL[a]).to_numpy(); k = np.isfinite(mu) & np.isfinite(M[h][a])
                r = M[h][a][k] - mu[k]
                out[f"h{h}"] = {"raw_vs_mkt": round(float(M[h][a][k].mean()), 3), "ctrl_vs_mkt": round(float(mu[k].mean()), 3), "resid": round(float(r.mean()), 3),
                                "resid_median": round(float(np.median(r)), 3), "matched": round(float(k.mean()), 3)}
                if h == 20:
                    yy = pd.Series(r).groupby(yr[a][k]).mean(); out["years_resid<0"] = f"{int((yy < 0).sum())}/{len(yy)}"; out["yearly"] = {int(y): round(float(z), 2) for y, z in yy.items()}
                    dd = pd.Series(r).groupby(day[a][k]).mean(); out["day_mean"] = round(float(dd.mean()), 3); out["day_se"] = round(float(dd.std() / np.sqrt(len(dd))), 3)
            res["cells"][f"{un} | {pn} | {gname}"] = out
            h20 = out["h20"]; print(f"{un:9} {pn} {gname:16} n={out['n']:7} days={out['days']:4} x1 {out['x1_mean']:+.2f} | h20 raw {h20['raw_vs_mkt']:+.2f} ctrl {h20['ctrl_vs_mkt']:+.2f} RESID {h20['resid']:+.2f} (med {h20['resid_median']:+.2f}, day {out['day_mean']:+.2f}±{out['day_se']:.2f}) yrs<0 {out['years_resid<0']} | h5 {out['h5']['resid']:+.2f} h10 {out['h10']['resid']:+.2f}", flush=True)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False); print("wrote")
