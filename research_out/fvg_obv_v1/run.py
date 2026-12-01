"""FVG_OBV_V1 — DESCRIPTIVE (user 2026-12-01 "danarchenebi shevamowmot, FVG da OBV"), two untested ideas from the TradingView review.
FVG (bullish, daily): bar j with low[j] > high[j-2] → zone [high[j-2], low[j]], CE = midpoint. Signal on the FIRST later bar t
(t-j ≤ 60) with low[t] ≤ CE (first return to 50 %); FVG_HOLD = also close[t] ≥ zone bottom; FVG_BIG = gap ≥ 0.5 ATR14. One fire per bar.
OBV silent accumulation: OBV > EMA20(OBV) and OBV > OBV[5] while |close − close[5]| ≤ 0.5 ATR14 → first bar of that state (OBV_ACC).
CMF_ACC: CMF20 ≥ 0.10 with the same flat price, first bar. Control FLAT = first bar of the flat-price state without the volume part.
Entry open t+1, exit close t+h; vs-mkt = minus the same-day mean of eligible bars. Liquid-500 + full; 2004-12 / 2013-21 / 2022-26."""
import os, sys, json
import numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days); yr = st.year[day]
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["open", "high", "low", "close", "volume", "avg_vol_20d", "atr_14"])
o, hi, lo, c, v, av, atr = (Bx[k].to_numpy(float) for k in ("open", "high", "low", "close", "volume", "avg_vol_20d", "atr_14")); del Bx
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
@njit(cache=False)
def path(o, hi, lo, tid, h):
    n = len(o); mfe = np.full(n, np.nan); mae = np.full(n, np.nan)
    for i in range(n - h):
        if tid[i + h] != tid[i] or o[i + 1] <= 0: continue
        e = o[i + 1]; mx = -1e9; mn = 1e9
        for k in range(i + 1, i + h + 1):
            if hi[k] / e - 1 > mx: mx = hi[k] / e - 1
            if lo[k] / e - 1 < mn: mn = lo[k] / e - 1
        mfe[i] = mx * 100; mae[i] = mn * 100
    return mfe, mae
@njit(cache=False)
def fvg(hi, lo, c, atr, tid):
    n = len(c); fire = np.zeros(n, np.bool_); hold = np.zeros(n, np.bool_); big = np.zeros(n, np.bool_)
    K = 64; zb = np.zeros(K); ce = np.zeros(K); zj = np.full(K, -1, np.int64); zbig = np.zeros(K, np.bool_)
    for i in range(n):
        if i == 0 or tid[i] != tid[i - 1]:
            for k in range(K): zj[k] = -1
        # 1) test existing gaps (created before today)
        for k in range(K):
            if zj[k] < 0: continue
            if i - zj[k] > 60: zj[k] = -1; continue
            if lo[i] <= ce[k]:
                fire[i] = True
                if c[i] >= zb[k]: hold[i] = True
                if zbig[k]: big[i] = True
                zj[k] = -1
        # 2) register today's gap
        if i >= 2 and tid[i - 2] == tid[i] and lo[i] > hi[i - 2]:
            for k in range(K):
                if zj[k] < 0:
                    zb[k] = hi[i - 2]; ce[k] = (hi[i - 2] + lo[i]) / 2.0; zj[k] = i
                    zbig[k] = (atr[i] > 0) and (lo[i] - hi[i - 2] >= 0.5 * atr[i]); break
    return fire, hold, big
FVG, FVG_HOLD, FVG_BIG = fvg(hi, lo, c, atr, tid)
samep = np.r_[False, tid[1:] == tid[:-1]]
dc = np.r_[np.nan, np.diff(c)]; dc[~samep] = np.nan
obv_step = np.where(dc > 0, v, np.where(dc < 0, -v, 0.0)); obv_step[~samep] = 0
g = pd.Series(obv_step).groupby(tid); obv = g.cumsum().to_numpy()
obv_s = pd.Series(obv).groupby(tid)
obv_ema = obv_s.transform(lambda s: s.ewm(span=20, adjust=False, min_periods=20).mean()).to_numpy()
obv5 = obv_s.shift(5).to_numpy(); c5 = pd.Series(c).groupby(tid).shift(5).to_numpy()
rng = hi - lo; mfm = np.where(rng > 0, ((c - lo) - (hi - c)) / np.where(rng > 0, rng, 1), 0.0)
mfv = pd.Series(mfm * v).groupby(tid).transform(lambda s: s.rolling(20, min_periods=20).sum()).to_numpy()
vs = pd.Series(v).groupby(tid).transform(lambda s: s.rolling(20, min_periods=20).sum()).to_numpy()
cmf = np.where(vs > 0, mfv / np.where(vs > 0, vs, 1), np.nan)
pos = pd.Series(tid).groupby(tid).cumcount().to_numpy()
flat = (np.abs(c - c5) <= 0.5 * atr) & (atr > 0) & (pos >= 60)
obv_st = flat & (obv > obv_ema) & (obv > obv5); cmf_st = flat & (cmf >= 0.10)
first = lambda s: s & ~np.r_[False, s[:-1] & samep[1:]]
FLAT, OBV_ACC, CMF_ACC = first(flat), first(obv_st), first(cmf_st)
R = {h: fwd(o, c, tid, h) for h in (5, 10, 20)}
U_all = elig & np.isfinite(R[20])
def dm(x):
    ok = U_all & np.isfinite(x); n = np.bincount(day[ok], minlength=nd); s = np.bincount(day[ok], x[ok], minlength=nd)
    return x - np.divide(s, n, out=np.full(nd, np.nan), where=n > 0)[day]
EX = {h: dm(R[h]) for h in R}; MFE, MAE = path(o, hi, lo, tid, 20)
rk = pd.Series(c * av).where(U_all).groupby(day).rank(ascending=False, method="first").to_numpy(); U_liq = U_all & (rk <= 500)
G = {"FVG 50% first return": FVG, "FVG + close holds zone": FVG_HOLD, "FVG big gap (≥0.5 ATR)": FVG_BIG, "FVG big + holds": FVG_BIG & FVG_HOLD,
     "OBV silent accumulation": OBV_ACC, "CMF ≥ 0.10 flat": CMF_ACC, "OBV + CMF": OBV_ACC & (cmf >= 0.10), "FLAT price (control)": FLAT, "all bars": np.ones(N, bool)}
PER = {"2004-12": (yr <= 2012), "2013-21": (yr >= 2013) & (yr <= 2021), "2022-26": yr >= 2022}
def stats(a):
    out = {"n": int(len(a)), "days": int(len(np.unique(day[a])))}
    for h in (5, 10, 20):
        r = R[h][a]; x = EX[h][a]; f = np.isfinite(r) & np.isfinite(x); r, x = r[f], x[f]
        if len(r) < 30: out[f"h{h}"] = None; continue
        out[f"h{h}"] = {"win%": round(float((r > 0).mean() * 100), 1), "PF": round(float(r[r > 0].sum() / -r[r <= 0].sum()), 2), "mean": round(float(r.mean()), 2),
                        "median": round(float(np.median(r)), 2), "vs_mkt": round(float(x.mean()), 2)}
        if h == 20:
            out["yearly_vs_mkt"] = {int(y): round(float(z), 2) for y, z in pd.Series(x).groupby(yr[a][f]).mean().items()}
    u, d = MFE[a], MAE[a]; f = np.isfinite(u)
    out["up_med"] = round(float(np.median(u[f])), 1) if f.sum() else None; out["down_med"] = round(float(np.median(d[f])), 1) if f.sum() else None
    return out
res = {"name": "FVG_OBV_V1", "status": "DESCRIPTIVE", "cells": {}}
for un, U in (("liquid500", U_liq), ("all", U_all)):
    for pn, P in PER.items():
        for gname, m in G.items():
            res["cells"][f"{un} | {pn} | {gname}"] = s = stats(np.flatnonzero(m & U & P)); h = s["h20"]
            print(f"{un:9} {pn} {gname:25} n={s['n']:8} | h20 win {h['win%']} PF {h['PF']} med {h['median']} vsM {h['vs_mkt']:+.2f} | h5 {s['h5']['vs_mkt']:+.2f} h10 {s['h10']['vs_mkt']:+.2f} | up {s['up_med']} dn {s['down_med']}", flush=True)
for un in ("liquid500", "all"):
    for gname in G:
        yy = {}
        for pn in PER: yy |= res["cells"][f"{un} | {pn} | {gname}"].get("yearly_vs_mkt", {})
        base = {}
        for pn in PER: base |= res["cells"][f"{un} | {pn} | all bars"].get("yearly_vs_mkt", {})
        res[f"{un} | {gname} | yrs>allbars"] = f"{sum(yy[y] > base.get(y, 0) for y in yy)}/{len(yy)}"
        print(un, gname, "years above all bars:", res[f"{un} | {gname} | yrs>allbars"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False); print("wrote")
