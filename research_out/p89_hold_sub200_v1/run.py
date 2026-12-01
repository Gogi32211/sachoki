"""P89_HOLD_SUB200_V1 — DESCRIPTIVE (user 2026-12-01, CTAS Jun-Jul 2026 "meorenairi shekumshva da p89-s kveta"): under a falling/flat
EMA200, a P89 thrust (open < EMA89 < close, close < EMA200), then several quiet bars that HOLD above EMA89 and stay under EMA200, then
(CTAS) a break of EMA200. Prior: this is state B "sub-200 rally" (close < EMA200, e9 > e20 > e50) = known universal suppressor.
P = P89 bar with close < EMA200.  HOLD3 = first bar t with ≥ 3 bars since P, every close since P ≥ EMA89 and < EMA200, mean (H−L)/ATR of
the last 3 bars ≤ 0.9 (quiet), within 10 bars of P.  BRK = first close > EMA200 within 15 bars of P with no close < EMA89 since P.
Controls: P failed (a close < EMA89 within 3 bars — not tradable, outcome reference from the P bar), all state-B bars, plain first
close > EMA200 (cross) without a P89 hold in the prior 15 bars. Entry open t+1, exit close t+h; vs-mkt = minus same-day eligible mean."""
import os, sys, json
import numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days); yr = st.year[day]
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["open", "high", "low", "close", "avg_vol_20d", "atr_14"])
o, hi, lo, c, av, atr = (Bx[k].to_numpy(float) for k in ("open", "high", "low", "close", "avg_vol_20d", "atr_14")); del Bx
@njit(cache=False)
def emas(c, tid):
    n = len(c); out = np.full((5, n), np.nan); spans = (9, 20, 50, 89, 200)
    for j in range(5):
        a = 2.0 / (spans[j] + 1); cnt = 0; e = 0.0
        for i in range(n):
            if i == 0 or tid[i] != tid[i - 1]: cnt = 0
            e = c[i] if cnt == 0 else a * c[i] + (1 - a) * e; cnt += 1
            if cnt >= spans[j]: out[j, i] = e
    return out
e9, e20, e50, e89, e200 = emas(c, tid)
@njit(cache=False)
def flags(o, hi, lo, c, atr, e9, e20, e50, e89, e200, tid):
    n = len(c)
    P = np.zeros(n, np.bool_); PF = np.zeros(n, np.bool_); HOLD = np.zeros(n, np.bool_); BRK = np.zeros(n, np.bool_); X200 = np.zeros(n, np.bool_); SB = np.zeros(n, np.bool_)
    lastP = -1; held = False; hold_done = False; brk_done = False; lastHoldOK = -10**9
    for i in range(n):
        if i == 0 or tid[i] != tid[i - 1]: lastP = -1
        if i < 220 or tid[i - 220] != tid[i] or not np.isfinite(e200[i]) or not np.isfinite(atr[i]) or atr[i] <= 0: continue
        SB[i] = c[i] < e200[i] and e9[i] > e20[i] and e20[i] > e50[i]
        if o[i] < e89[i] and c[i] > e89[i] and c[i] < e200[i]:
            P[i] = True; lastP = i; held = True; hold_done = False; brk_done = False
            for k in range(i + 1, min(i + 4, n)):
                if tid[k] != tid[i]: break
                if c[k] < e89[k]: PF[i] = True; break
            continue
        x200 = c[i] > e200[i] and c[i - 1] <= e200[i - 1]
        if lastP >= 0 and i - lastP <= 15:
            if c[i] < e89[i]: held = False
            if held and not hold_done and i - lastP >= 3 and i - lastP <= 10 and c[i] < e200[i]:
                ok = True
                for k in range(lastP + 1, i + 1):
                    if c[k] < e89[k] or c[k] >= e200[k]: ok = False
                q = 0.0
                for k in range(i - 2, i + 1): q += (hi[k] - lo[k]) / atr[k]
                if ok and q / 3.0 <= 0.9: HOLD[i] = True; hold_done = True; lastHoldOK = i
            if held and not brk_done and x200: BRK[i] = True; brk_done = True; continue
        if x200 and not (i - lastHoldOK <= 15): X200[i] = True
    return P, PF, HOLD, BRK, X200, SB
P, PF, HOLD, BRK, X200, SB = flags(o, hi, lo, c, atr, e9, e20, e50, e89, e200, tid)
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
G = {"P89 under EMA200 (all)": P, "  P89 that failed (ref)": PF, "  P89 that held ≥3 bars": P & ~PF, "HOLD3 quiet hold (entry)": HOLD,
     "BRK EMA200 break after hold": BRK, "CTRL plain EMA200 cross": X200, "state B bars (sub-200 rally)": SB, "all bars": np.ones(N, bool)}
PER = {"2004-12": yr <= 2012, "2013-21": (yr >= 2013) & (yr <= 2021), "2022-26": yr >= 2022}
res = {"name": "P89_HOLD_SUB200_V1", "status": "DESCRIPTIVE", "cells": {}}
for un, U in (("liquid500", U_liq), ("all", U_all)):
    for pn, Pm in PER.items():
        for g, m in G.items():
            a = np.flatnonzero(m & U & Pm); out = {"n": int(len(a)), "tickers": int(len(np.unique(tid[a])))}
            if len(a) < 30: res["cells"][f"{un} | {pn} | {g}"] = out; print(un, pn, g, "n", len(a)); continue
            for h in (5, 10, 20):
                r = R[h][a]; x = EX[h][a]; f = np.isfinite(r) & np.isfinite(x); r, x = r[f], x[f]
                out[f"h{h}"] = {"win%": round(float((r > 0).mean() * 100), 1), "PF": round(float(r[r > 0].sum() / -r[r <= 0].sum()), 2),
                                "median": round(float(np.median(r)), 2), "vs_mkt": round(float(x.mean()), 2)}
                if h == 20: out["yearly"] = {int(y): round(float(z), 2) for y, z in pd.Series(x).groupby(yr[a][f]).mean().items()}
            u, d, fi = MFE[a], MAE[a], FIRST[a]; k = np.isfinite(u)
            out["path"] = {"up_med": round(float(np.median(u[k])), 1), "down_med": round(float(np.median(d[k])), 1),
                           "first+10%": round(float((fi[k] == 1).mean() * 100), 1), "first-10%": round(float((fi[k] == -1).mean() * 100), 1)}
            res["cells"][f"{un} | {pn} | {g}"] = out; h = out["h20"]; p = out["path"]
            print(f"{un:9} {pn} {g:30} n={out['n']:8} tk={out['tickers']:5} | h20 win {h['win%']} PF {h['PF']} med {h['median']:+.2f} vsM {h['vs_mkt']:+.2f} | h5 {out['h5']['vs_mkt']:+.2f} h10 {out['h10']['vs_mkt']:+.2f} | up {p['up_med']} dn {p['down_med']} +10 {p['first+10%']} -10 {p['first-10%']}", flush=True)
for un in ("liquid500", "all"):
    base = {}; [base.update(res["cells"][f"{un} | {p} | all bars"].get("yearly", {})) for p in PER]
    for g in G:
        if g == "all bars": continue
        yy = {}; [yy.update(res["cells"][f"{un} | {p} | {g}"].get("yearly", {})) for p in PER]
        print(un, g, "years above all bars:", f"{sum(yy[y] > base.get(y, 0) for y in yy)}/{len(yy)}")
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False); print("wrote")
