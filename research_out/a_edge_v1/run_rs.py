"""A_EDGE_RS (A_EDGE_V1 part 2) — DESCRIPTIVE (user 2026-12-01 "magali A + EDGE + RS?"); RS = lake C:rs == 1 (🏆 sector-RS intact). Win/loss at h5/h10/h20, entry open t+1, exit close t+h, no Book.
Groups: A≥20 ∧ EDGE · A≥20 without EDGE · EDGE with A<20 · all bars. EDGE = any Edge fire on t: 2004-21 lake atoms EDGE:* (hist replay),
2021-07+ v4:x_edges_any (prod). A = frozen v3 points (built on 2004-21 → in-sample there; 2022-26 = where A was validated). Already seen:
A_SCORE_CONTEXT_V1 (EDGE inside A dec10 +0.12 vs +0.61 outside, 0/5 yrs). Universe: lake eligible + point-in-time liquid-500."""
import os, sys, json
import numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend"); sys.path.insert(0, f"{ROOT}/research_out/protocol_v2")
from analytics import paths
from analytics.engine import Store
from book2 import block_bound
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days)
z = np.load(f"{ROOT}/research_out/row_score3/data_scores_freeze_v3.npz"); el = z["el"]
A = np.full(N, np.nan); A[el] = z["A"].astype(float)
O = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]); elig = O.eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["open", "close", "avg_vol_20d"]); o = Bx.open.to_numpy(float); c = Bx.close.to_numpy(float); av = Bx.avg_vol_20d.to_numpy(float); del Bx
yr = np.array([int(x[:4]) for x in st.days])[day]
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
RET = {f"h{h}": fwd(o, c, tid, h) for h in (5, 10, 20)}
def mkt(r):
    ok = elig & np.isfinite(r); n = np.bincount(day[ok], minlength=nd); s = np.bincount(day[ok], r[ok], minlength=nd)
    return r - np.divide(s, n, out=np.full(nd, np.nan), where=n > 0)[day]
EX = {k: mkt(v) for k, v in RET.items()}
EDGE = np.zeros(N, bool); names = [n for n in st.idx if n.startswith("EDGE:")] + ["v4:x_edges_any"]
for n_ in names: EDGE[st.atom_rows(n_)] = True
print("EDGE atoms", len(names), "fires by year", {int(y): int((EDGE & elig & (yr == y)).sum()) for y in range(2004, 2027, 2)}, flush=True)
U_all = elig & np.isfinite(A)
rk = pd.Series(c * av).where(U_all).groupby(day).rank(ascending=False, method="first").to_numpy(); U_liq = U_all & (rk <= 500)
hiA = A >= 20
RS = np.asarray(st.dense_arr("C:rs")) == 1
print("RS share of eligible", round(float(RS[U_all].mean()), 3), flush=True)
G = {"A≥20 + EDGE + RS": hiA & EDGE & RS, "EDGE + RS, A<20": EDGE & RS & ~hiA, "A≥20 + EDGE, no RS": hiA & EDGE & ~RS, "EDGE, no RS, A<20": EDGE & ~RS & ~hiA,
     "A≥20 + RS, no EDGE": hiA & RS & ~EDGE, "RS only (no EDGE, A<20)": RS & ~EDGE & ~hiA, "all bars": np.ones(N, bool)}
PER = {"2004-21": yr <= 2021, "2022-26": yr >= 2022}
def wl(m):
    a = np.flatnonzero(m); out = {"n": int(len(a)), "days": int(len(np.unique(day[a])))}
    for k in ("h5", "h10", "h20"):
        r = RET[k][a]; x = EX[k][a]; f = np.isfinite(r) & np.isfinite(x); r, x = r[f], x[f]
        if len(r) < 30: out[k] = None; continue
        w, l = r[r > 0], r[r <= 0]
        out[k] = {"win%": round(float((r > 0).mean() * 100), 1), "beat_mkt%": round(float((x > 0).mean() * 100), 1), "PF": round(float(w.sum() / -l.sum()), 2),
                  "mean": round(float(r.mean()), 2), "median": round(float(np.median(r)), 2), "vs_mkt": round(float(x.mean()), 2),
                  "loss>10%": round(float((r < -10).mean() * 100), 1)}
        if k == "h20":
            out["h20_years_vs_mkt"] = {int(y): round(float(v), 2) for y, v in pd.Series(x).groupby(yr[a][f]).mean().items()}
    return out
res = {"name": "A_EDGE_V1", "status": "DESCRIPTIVE", "cells": {}}
for un, U in (("liquid500", U_liq), ("all", U_all)):
    for pn, P in PER.items():
        for g, m in G.items():
            res["cells"][f"{un} | {pn} | {g}"] = v = wl(m & U & P)
            print(un, pn, g, v["n"], v["h20"] and {k: v["h20"][k] for k in ("win%", "PF", "mean", "vs_mkt")}, flush=True)
json.dump(res, open(f"{H}/RESULT_RS.json", "w"), indent=1, ensure_ascii=False); print("wrote")
