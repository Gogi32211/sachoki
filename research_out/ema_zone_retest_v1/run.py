"""EMA_ZONE_RETEST_V1 — DESCRIPTIVE (user 2026-12-01, CTAS Sep-Oct 2026 example "emebs shoris retestis adgili"): buy the first ZONE
day vs buy the RECLAIM after the zone. Context (all variants): EMA50 > EMA200, EMA200 rising (> its value 20 bars ago), close > EMA200.
ZONE bar = low < EMA50 and close > EMA200. Episode window = last 15 bars (t-15..t-1), with no close below EMA200 inside it.
V1 FIRST_ZONE: first zone bar (previous bar not zone).
V2 RECLAIM: close > max(EMA9,20,50), previous close ≤ previous max, ≥ 3 zone bars in the window.
V3 RECLAIM + RETEST: V2 + some low in the window ≤ EMA200 + 0.5 ATR14.  V4: ≥ 2 separate touches (touch bars not adjacent).
V5: V3 + compression (EMA9/20/50 spread ≤ 1 ATR on t-1) + quiet volume (mean vol of t-5..t-1 ≤ 0.8 × SMA20 vol).
CTRL RECLAIM_NOZONE: same reclaim cross in context but < 3 zone bars in the window. Entry open t+1, exit close t+h; vs-mkt = minus
same-day eligible mean; MFE/MAE 20 d; first touch +10 % vs −10 %. Liquid-500 + full; 2004-12 / 2013-21 / 2022-26."""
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
def emas(c, tid):
    n = len(c); out = np.full((4, n), np.nan); spans = (9, 20, 50, 200)
    for j in range(4):
        a = 2.0 / (spans[j] + 1); cnt = 0; e = 0.0
        for i in range(n):
            if i == 0 or tid[i] != tid[i - 1]: cnt = 0
            e = c[i] if cnt == 0 else a * c[i] + (1 - a) * e; cnt += 1
            if cnt >= spans[j]: out[j, i] = e
    return out
E = emas(c, tid); e9, e20, e50, e200 = E
@njit(cache=False)
def flags(o, hi, lo, c, v, atr, e9, e20, e50, e200, tid):
    n = len(c); W = 15
    f1 = np.zeros(n, np.bool_); f2 = np.zeros(n, np.bool_); f3 = np.zeros(n, np.bool_); f4 = np.zeros(n, np.bool_); f5 = np.zeros(n, np.bool_); fc = np.zeros(n, np.bool_)
    for i in range(n):
        if i < 220 or tid[i - 220] != tid[i]: continue
        if not (np.isfinite(e200[i]) and np.isfinite(e200[i - 20]) and np.isfinite(atr[i]) and atr[i] > 0): continue
        ctx = e50[i] > e200[i] and e200[i] > e200[i - 20] and c[i] > e200[i]
        if not ctx: continue
        zone_i = lo[i] < e50[i]; zone_p = lo[i - 1] < e50[i - 1] and c[i - 1] > e200[i - 1]
        if zone_i and not zone_p: f1[i] = True
        mx = max(e9[i], e20[i], e50[i]); mxp = max(e9[i - 1], e20[i - 1], e50[i - 1])
        if not (c[i] > mx and c[i - 1] <= mxp): continue
        nz = 0; broke = False; touches = 0; lastt = -10
        for k in range(i - W, i):
            if c[k] < e200[k]: broke = True
            if lo[k] < e50[k] and c[k] > e200[k]: nz += 1
            if lo[k] <= e200[k] + 0.5 * atr[k]:
                if k - lastt > 1: touches += 1
                lastt = k
        if broke: continue
        if nz < 3: fc[i] = True; continue
        f2[i] = True
        if touches >= 1: f3[i] = True
        if touches >= 2: f4[i] = True
        spread = max(e9[i - 1], e20[i - 1], e50[i - 1]) - min(e9[i - 1], e20[i - 1], e50[i - 1])
        sv5 = 0.0; sv20 = 0.0
        for k in range(i - 5, i): sv5 += v[k]
        for k in range(i - 20, i): sv20 += v[k]
        if touches >= 1 and spread <= atr[i - 1] and sv20 > 0 and (sv5 / 5) <= 0.8 * (sv20 / 20): f5[i] = True
    return f1, f2, f3, f4, f5, fc
F1, F2, F3, F4, F5, FC = flags(o, hi, lo, c, v, atr, e9, e20, e50, e200, tid)
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
@njit(cache=False)
def path(o, hi, lo, tid, h, t):
    n = len(o); mfe = np.full(n, np.nan); mae = np.full(n, np.nan); first = np.full(n, -9, np.int8)
    for i in range(n - h):
        if tid[i + h] != tid[i] or o[i + 1] <= 0: continue
        e = o[i + 1]; mx = -1e9; mn = 1e9; f = 0
        for k in range(i + 1, i + h + 1):
            up = hi[k] / e - 1; dn = lo[k] / e - 1
            if up > mx: mx = up
            if dn < mn: mn = dn
            if f == 0:
                if up >= t and dn <= -t: f = 2
                elif up >= t: f = 1
                elif dn <= -t: f = -1
        mfe[i] = mx * 100; mae[i] = mn * 100; first[i] = f
    return mfe, mae, first
R = {h: fwd(o, c, tid, h) for h in (5, 10, 20)}; MFE, MAE, FIRST = path(o, hi, lo, tid, 20, 0.10)
U_all = elig & np.isfinite(R[20])
def dm(x):
    ok = U_all & np.isfinite(x); n = np.bincount(day[ok], minlength=nd); s = np.bincount(day[ok], x[ok], minlength=nd)
    return x - np.divide(s, n, out=np.full(nd, np.nan), where=n > 0)[day]
EX = {h: dm(R[h]) for h in R}
rk = pd.Series(c * av).where(U_all).groupby(day).rank(ascending=False, method="first").to_numpy(); U_liq = U_all & (rk <= 500)
G = {"V1 first zone day": F1, "V2 reclaim after zone": F2, "V3 reclaim + EMA200 retest": F3, "V4 reclaim + 2 retests": F4,
     "V5 V3 + compression + quiet vol": F5, "CTRL reclaim, no zone": FC, "all bars": np.ones(N, bool)}
PER = {"2004-12": yr <= 2012, "2013-21": (yr >= 2013) & (yr <= 2021), "2022-26": yr >= 2022}
res = {"name": "EMA_ZONE_RETEST_V1", "status": "DESCRIPTIVE", "cells": {}}
for un, U in (("liquid500", U_liq), ("all", U_all)):
    for pn, P in PER.items():
        for g, m in G.items():
            a = np.flatnonzero(m & U & P); out = {"n": int(len(a)), "days": int(len(np.unique(day[a]))), "tickers": int(len(np.unique(tid[a])))}
            for h in (5, 10, 20):
                r = R[h][a]; x = EX[h][a]; f = np.isfinite(r) & np.isfinite(x); r, x = r[f], x[f]
                out[f"h{h}"] = {"win%": round(float((r > 0).mean() * 100), 1), "PF": round(float(r[r > 0].sum() / -r[r <= 0].sum()), 2), "mean": round(float(r.mean()), 2),
                                "median": round(float(np.median(r)), 2), "vs_mkt": round(float(x.mean()), 2)}
                if h == 20: out["yearly"] = {int(y): round(float(z), 2) for y, z in pd.Series(x).groupby(yr[a][f]).mean().items()}
            u, d, fi = MFE[a], MAE[a], FIRST[a]; k = np.isfinite(u)
            out["path"] = {"up_med": round(float(np.median(u[k])), 1), "down_med": round(float(np.median(d[k])), 1),
                           "first+10%": round(float((fi[k] == 1).mean() * 100), 1), "first-10%": round(float((fi[k] == -1).mean() * 100), 1)}
            res["cells"][f"{un} | {pn} | {g}"] = out; h = out["h20"]; p = out["path"]
            print(f"{un:9} {pn} {g:32} n={out['n']:7} tk={out['tickers']:5} | h20 win {h['win%']} PF {h['PF']} med {h['median']:+.2f} vsM {h['vs_mkt']:+.2f} | h5 {out['h5']['vs_mkt']:+.2f} h10 {out['h10']['vs_mkt']:+.2f} | up {p['up_med']} dn {p['down_med']} +10 {p['first+10%']} -10 {p['first-10%']}", flush=True)
for un in ("liquid500", "all"):
    base = {}; [base.update(res["cells"][f"{un} | {p} | all bars"]["yearly"]) for p in PER]
    for g in G:
        if g == "all bars": continue
        yy = {}; [yy.update(res["cells"][f"{un} | {p} | {g}"]["yearly"]) for p in PER]
        res[f"{un} | {g} | yrs>all"] = f"{sum(yy[y] > base.get(y, 0) for y in yy)}/{len(yy)}"; print(un, g, "years above all bars:", res[f"{un} | {g} | yrs>all"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False); print("wrote")
