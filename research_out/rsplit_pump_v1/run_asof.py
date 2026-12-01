"""RSPLIT_PUMP_V1 — DESCRIPTIVE (user 2026-12-01 "ki, chamotvirte da shevamowmot"): the reverse-split gate of the user's
SMX-style Pump Scanner v3. Splits: Massive /v3/reference/splits 2003-2026 (28,934 rows), reverse = split_from/split_to ≥ 2, joined by
raw symbol (lake BARS.sym) on execution date (ticker reuse possible). POST_RS = 3..180 bars after a reverse split (first 2 bars skipped
for seam safety). IGN (scanner ignition, causal): close > max(high[1..20]), vol ≥ 2 × SMA20(vol), TR ≥ 1.25 ATR14, close in top 45 % of
the bar range, price 0.2-50, median 20-day $ volume ≤ 15 M. BASE: (max high − min low)/min low over the 18 bars before t ≤ 12 %.
Groups: all bars; POST_RS bars; IGN with/without POST_RS; IGN+BASE with/without POST_RS. Entry open t+1, exit close t+h, full
eligible universe (micro caps), vs-mkt = minus same-day eligible mean; mean AND median (lottery check), 1/99 trimmed mean."""
import os, sys, json
import numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days); yr = st.year[day]
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["sym", "d", "open", "high", "low", "close", "volume", "atr_14"])
sym = Bx.sym.astype(str).str.split("~").str[0].to_numpy(); dd = Bx.d.astype(str).str[:10].to_numpy()
o, hi, lo, c, v, atr = (Bx[k].to_numpy(float) for k in ("open", "high", "low", "close", "volume", "atr_14")); del Bx
S = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/massive/splits/splits_all.parquet")
S = S[(S.split_to > 0) & (S.split_from / S.split_to >= 2)].copy(); S["d"] = S.execution_date.astype(str).str[:10]
print("reverse splits ≥2:1", len(S), "tickers", S.ticker.nunique(), flush=True)
L = pd.DataFrame({"sym": sym, "d": pd.to_datetime(dd), "i": np.arange(N)}).sort_values("d")
SS = pd.DataFrame({"sym": S.ticker.astype(str).to_numpy(), "d": pd.to_datetime(S.d)}).sort_values("d")
mm = pd.merge_asof(SS, L, on="d", by="sym", direction="forward", tolerance=pd.Timedelta(days=7))
hit = mm.i.to_numpy()
RSBAR = np.zeros(N, bool); RSBAR[hit[np.isfinite(hit)].astype(np.int64)] = True
print("reverse splits matched (first bar within 7 days after)", int(np.isfinite(hit).sum()), f"({np.isfinite(hit).mean()*100:.1f} %)", flush=True)
# why unmatched: symbol never in lake at all
insyms = set(np.unique(sym)); print("unmatched whose symbol is not in the lake at all", int((~np.isfinite(hit) & ~SS.sym.isin(insyms).to_numpy()).sum()), flush=True)
# post-RS price-jump check: lake close ratio across the split bar (adjusted data → ≈1, raw → ≈ ratio)
@njit(cache=False)
def since(flag, tid):
    n = len(flag); out = np.full(n, 10**6, np.int64); last = -1
    for i in range(n):
        if i == 0 or tid[i] != tid[i - 1]: last = -1
        if flag[i]: last = i
        if last >= 0: out[i] = i - last
    return out
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
@njit(cache=False)
def ign(hi, lo, c, v, atr, tid):
    n = len(c); brk = np.zeros(n, np.bool_); rv = np.full(n, np.nan); base = np.zeros(n, np.bool_)
    for i in range(n):
        if i < 21 or tid[i - 21] != tid[i]: continue
        mh = -1e18; ml = 1e18; sv = 0.0
        for k in range(i - 20, i):
            if hi[k] > mh: mh = hi[k]
            sv += v[k]
        brk[i] = c[i] > mh; rv[i] = v[i] / (sv / 20.0) if sv > 0 else np.nan
        mh = -1e18; ml = 1e18
        for k in range(i - 18, i):
            if hi[k] > mh: mh = hi[k]
            if lo[k] < ml: ml = lo[k]
        base[i] = ml > 0 and (mh - ml) / ml <= 0.12
    return brk, rv, base
BRK, RV, BASE = ign(hi, lo, c, v, atr, tid)
samep = np.r_[False, tid[1:] == tid[:-1]]; pc = np.r_[np.nan, c[:-1]]; pc[~samep] = np.nan
tr = np.fmax(hi - lo, np.fmax(np.abs(hi - pc), np.abs(lo - pc)))
rngp = np.where(hi > lo, (c - lo) / (hi - lo), 0.0)
medDV = pd.Series(c * v).groupby(tid).transform(lambda s: s.rolling(20, min_periods=20).median()).to_numpy()
IGN = BRK & (RV >= 2) & (tr >= 1.25 * atr) & (rngp >= 0.55) & (c >= 0.2) & (c <= 50) & (medDV <= 15e6)
SN = since(RSBAR, tid); POST = (SN >= 3) & (SN <= 180)
R = {h: fwd(o, c, tid, h) for h in (5, 10, 20)}
U = elig & np.isfinite(R[20])
def dm(x):
    ok = U & np.isfinite(x); n = np.bincount(day[ok], minlength=nd); s = np.bincount(day[ok], x[ok], minlength=nd)
    return x - np.divide(s, n, out=np.full(nd, np.nan), where=n > 0)[day]
EX = {h: dm(R[h]) for h in R}
G = {"all bars": np.ones(N, bool), "post reverse split (3-180 bars)": POST, "low-$vol micro (medDV≤15M, $0.2-50)": (medDV <= 15e6) & (c >= 0.2) & (c <= 50),
     "IGN, no recent RS": IGN & ~POST, "IGN after RS": IGN & POST, "IGN+BASE, no RS": IGN & BASE & ~POST, "IGN+BASE after RS": IGN & BASE & POST}
PER = {"2004-12": yr <= 2012, "2013-21": (yr >= 2013) & (yr <= 2021), "2022-26": yr >= 2022, "ALL": yr > 0}
res = {"name": "RSPLIT_PUMP_V1", "status": "DESCRIPTIVE", "cells": {}}
for pn, P in PER.items():
    for gname, m in G.items():
        a = np.flatnonzero(m & U & P); out = {"n": int(len(a)), "days": int(len(np.unique(day[a]))), "tickers": int(len(np.unique(tid[a])))}
        for h in (5, 10, 20):
            r = R[h][a]; x = EX[h][a]; f = np.isfinite(r) & np.isfinite(x); r, x = r[f], x[f]
            if len(r) < 20: out[f"h{h}"] = None; continue
            lo_, hi_ = np.percentile(x, [1, 99]); xt = x[(x >= lo_) & (x <= hi_)]
            out[f"h{h}"] = {"win%": round(float((r > 0).mean() * 100), 1), "PF": round(float(r[r > 0].sum() / -r[r <= 0].sum()), 2), "mean": round(float(r.mean()), 2),
                            "median": round(float(np.median(r)), 2), "vs_mkt": round(float(x.mean()), 2), "vs_mkt_median": round(float(np.median(x)), 2),
                            "vs_mkt_trim": round(float(xt.mean()), 2), "gain>=30%": round(float((r >= 30).mean() * 100), 1), "loss<=-30%": round(float((r <= -30).mean() * 100), 1)}
            if h == 20 and pn == "ALL": out["yearly"] = {int(y): round(float(z), 2) for y, z in pd.Series(x).groupby(yr[a][f]).mean().items()}
        res["cells"][f"{pn} | {gname}"] = out; h = out["h20"]
        if h: print(f"{pn} {gname:36} n={out['n']:8} tk={out['tickers']:5} | h20 win {h['win%']} PF {h['PF']} med {h['median']:+.2f} vsM {h['vs_mkt']:+.2f} (med {h['vs_mkt_median']:+.2f}, trim {h['vs_mkt_trim']:+.2f}) ≥+30% {h['gain>=30%']} ≤−30% {h['loss<=-30%']} | h5 {out['h5']['vs_mkt']:+.2f} h10 {out['h10']['vs_mkt']:+.2f}", flush=True)
        else: print(pn, gname, "n", out["n"])
json.dump(res, open(f"{H}/RESULT_ASOF.json", "w"), indent=1, ensure_ascii=False); print("wrote")
