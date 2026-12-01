"""RSIK_WD_V1 — DESCRIPTIVE (user 2026-12-01 "danarchenebic shevamowmot"): last two testable ideas from the TradingView review.
RSI-KERNEL (after Flux "RSI Kernel Optimized"): per ticker, RSI14 at CONFIRMED pivot lows (21 left / 21 right; a pivot is used only
from bar p+21). level_t = median of the last ≤ 300 such RSIs (≥ 5 needed). KZ = first bar with RSI ≤ level + 1. Also KZ_TIGHT =
first bar inside [p25, p75] of the past pivot RSIs. Matched control: same universe/period bars NOT in the arm, in the same RSI 5-pt bin
× price band × ATR quintile → residual = what the ticker-specific level adds over the plain RSI level.
W+D ZONE (user Pine 261024_WD_ZONE_V3): weekly EMA9>20>50>200 and weekly high ≥ EMA20_w and low ≤ EMA9_w (last COMPLETED week; the
current week counts only on its last trading day); daily EMA50 > EMA9 > EMA200 and open & close between EMA200 and EMA9; first day.
Controls: DAILY-only zone entry, weekly-cond-only, all bars. Entry open t+1, plain win/loss, vs-mkt = minus same-day eligible mean."""
import os, sys, json
import numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days); yr = st.year[day]
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["open", "high", "low", "close", "avg_vol_20d", "rsi_14"])
o, hi, lo, c, av, rsi = (Bx[k].to_numpy(float) for k in ("open", "high", "low", "close", "avg_vol_20d", "rsi_14")); del Bx
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
@njit(cache=False)
def kernel(lo, rsi, tid, L):
    n = len(lo); lev = np.full(n, np.nan); q1 = np.full(n, np.nan); q3 = np.full(n, np.nan)
    buf = np.zeros(300); cnt = 0; start = 0
    for i in range(n):
        if i == 0 or tid[i] != tid[i - 1]: cnt = 0; start = i
        p = i - L
        if p - L >= start and np.isfinite(rsi[p]):
            ok = True
            for k in range(p - L, i + 1):
                if lo[k] < lo[p]: ok = False; break
            if ok:
                if cnt < 300: buf[cnt] = rsi[p]; cnt += 1
                else:
                    for k in range(299): buf[k] = buf[k + 1]
                    buf[299] = rsi[p]
        if cnt >= 5:
            s = np.sort(buf[:cnt]); lev[i] = np.median(s); q1[i] = s[int(0.25 * (cnt - 1))]; q3[i] = s[int(0.75 * (cnt - 1))]
    return lev, q1, q3
LEV, Q1, Q3 = kernel(lo, rsi, tid, 21)
samep = np.r_[False, tid[1:] == tid[:-1]]
first = lambda s: s & ~np.r_[False, s[:-1] & samep[1:]]
KZ = first(np.isfinite(LEV) & (rsi <= LEV + 1)); KZT = first(np.isfinite(Q1) & (rsi >= Q1) & (rsi <= Q3))
# --- W+D ---
gc = pd.Series(c).groupby(tid)
e = {n_: gc.transform(lambda s, n_=n_: s.ewm(span=n_, adjust=False, min_periods=n_).mean()).to_numpy() for n_ in (9, 50, 200)}
dts = pd.to_datetime(pd.Series(np.asarray(st.days)[day]))
wk = (dts.dt.isocalendar().year.astype(int) * 100 + dts.dt.isocalendar().week.astype(int)).to_numpy()
df = pd.DataFrame({"tid": tid, "wk": wk, "h": hi, "l": lo, "c": c})
W = df.groupby(["tid", "wk"], sort=False).agg(h=("h", "max"), l=("l", "min"), c=("c", "last")).reset_index()
gw = W.groupby("tid").c
for n_ in (9, 20, 50, 200): W[f"e{n_}"] = gw.transform(lambda s, n_=n_: s.ewm(span=n_, adjust=False, min_periods=n_).mean())
W["wcond"] = (W.e9 > W.e20) & (W.e20 > W.e50) & (W.e50 > W.e200) & (W.h >= W.e20) & (W.l <= W.e9)
W["wcond_prev"] = W.groupby("tid").wcond.shift(1).fillna(False).astype(bool)
key = pd.MultiIndex.from_arrays([tid, wk]); Wi = W.set_index(["tid", "wk"])
cur = Wi.wcond.reindex(key).to_numpy(bool); prv = Wi.wcond_prev.reindex(key).to_numpy(bool)
last_of_week = ~np.r_[(tid[1:] == tid[:-1]) & (wk[1:] == wk[:-1]), False]
WC = np.where(last_of_week, cur, prv)
DC = (e[50] > e[9]) & (e[9] > e[200]) & (o > e[200]) & (o < e[9]) & (c > e[200]) & (c < e[9])
WD = first(WC & DC); DONLY = first(DC); WONLY = first(WC)
R = {h: fwd(o, c, tid, h) for h in (5, 10, 20)}
U_all = elig & np.isfinite(R[20])
def dm(x):
    ok = U_all & np.isfinite(x); n = np.bincount(day[ok], minlength=nd); s = np.bincount(day[ok], x[ok], minlength=nd)
    return x - np.divide(s, n, out=np.full(nd, np.nan), where=n > 0)[day]
EX = {h: dm(R[h]) for h in R}
rk = pd.Series(c * av).where(U_all).groupby(day).rank(ascending=False, method="first").to_numpy(); U_liq = U_all & (rk <= 500)
band = np.asarray(st.dense_arr("C:band")).astype(int); atrq = np.asarray(st.dense_arr("C:atrq")).astype(int)
rb = np.where(np.isfinite(rsi), np.clip(rsi // 5, 0, 19), -1).astype(int); CELL = rb * 100 + band * 10 + atrq
G = {"RSI-kernel ≤ median+1": KZ, "RSI-kernel in IQR": KZT, "W+D zone entry": WD, "daily zone only": DONLY, "weekly cond only": WONLY, "all bars": np.ones(N, bool)}
PER = {"2004-12": yr <= 2012, "2013-21": (yr >= 2013) & (yr <= 2021), "2022-26": yr >= 2022}
res = {"name": "RSIK_WD_V1", "status": "DESCRIPTIVE", "cells": {}}
for un, U in (("liquid500", U_liq), ("all", U_all)):
    for pn, P in PER.items():
        for gname, m in G.items():
            a = np.flatnonzero(m & U & P); out = {"n": int(len(a)), "days": int(len(np.unique(day[a])))}
            for h in (5, 10, 20):
                r = R[h][a]; x = EX[h][a]; f = np.isfinite(r) & np.isfinite(x)
                out[f"h{h}"] = {"win%": round(float((r[f] > 0).mean() * 100), 1), "PF": round(float(r[f][r[f] > 0].sum() / -r[f][r[f] <= 0].sum()), 2),
                                "median": round(float(np.median(r[f])), 2), "vs_mkt": round(float(x[f].mean()), 2)}
            x = EX[20][a]; f = np.isfinite(x); out["yearly"] = {int(y): round(float(z), 2) for y, z in pd.Series(x[f]).groupby(yr[a][f]).mean().items()}
            if gname.startswith("RSI-kernel"):
                base = U & P & ~m & np.isfinite(EX[20]); cm = pd.Series(EX[20][base]).groupby(CELL[base]).mean()
                mu = cm.reindex(CELL[a]).to_numpy(); k = np.isfinite(mu) & np.isfinite(EX[20][a]); out["rsi_matched_resid_h20"] = round(float((EX[20][a][k] - mu[k]).mean()), 3)
                out["rsi_mean"] = round(float(np.nanmean(rsi[a])), 1)
            res["cells"][f"{un} | {pn} | {gname}"] = out; h = out["h20"]
            print(f"{un:9} {pn} {gname:22} n={out['n']:8} | h20 win {h['win%']} PF {h['PF']} med {h['median']} vsM {h['vs_mkt']:+.2f} | h5 {out['h5']['vs_mkt']:+.2f} h10 {out['h10']['vs_mkt']:+.2f}"
                  + (f" | RSI {out['rsi_mean']} matched-resid {out['rsi_matched_resid_h20']:+.2f}" if 'rsi_mean' in out else ""), flush=True)
for un in ("liquid500", "all"):
    base = {};  [base.update(res["cells"][f"{un} | {p} | all bars"]["yearly"]) for p in PER]
    for gname in G:
        if gname == "all bars": continue
        yy = {}; [yy.update(res["cells"][f"{un} | {p} | {gname}"]["yearly"]) for p in PER]
        print(un, gname, "years above all bars:", f"{sum(yy[y] > base.get(y, 0) for y in yy)}/{len(yy)}")
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False); print("wrote")
