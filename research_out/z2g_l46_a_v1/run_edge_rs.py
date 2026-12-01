"""Z2G_L46_A_V1 run_edge_rs — user 2026-12-01 "A 1-9 Z2G L46 + EDGE + RS gazome". A 1-9 was picked POST-HOC from 2022-26 (best band there).
Z2G_L46_A_V1 — DESCRIPTIVE (user 2026-12-01 "Z2G L46 magali A vs dabali A gazome"). No Book: win/loss h5/h10/h20
(entry open t+1, exit close t+h), vs same-day eligible-bar mean, MFE/MAE over 20 bars, first touch ±10 %.
Bars with tz == Z2G and lsig == L46 on t (zone_pcross daily store, causal) split by frozen v3 A (A ≥ 20 / 10-19 / 1-9 / 0).
Context: all Z2G·L46, all bars. Universes: liquid-500 point-in-time + full eligible. A = in-sample 2004-21, 2022-26 = validated window."""
import os, sys, json
import numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days)
z = np.load(f"{ROOT}/research_out/row_score3/data_scores_freeze_v3.npz"); A = np.full(N, np.nan); A[z["el"]] = z["A"].astype(float)
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["sym", "d", "open", "high", "low", "close", "avg_vol_20d"])
assert len(Bx) == N
key = pd.DataFrame({"sym": Bx.sym.astype(str).to_numpy(), "d": Bx.d.astype(str).str[:10].to_numpy(), "i": np.arange(N)})
o, hi, lo, c, av = (Bx[k].to_numpy(float) for k in ("open", "high", "low", "close", "avg_vol_20d")); del Bx
zp = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet", columns=["sym", "d", "tz", "lsig"])
zp["sym"] = zp.sym.astype(str); zp["d"] = zp.d.astype(str).str[:10]
zp = zp[(zp.tz.astype(str) == "Z2G") & (zp.lsig.astype(str) == "L46")]
j = key.merge(zp[["sym", "d"]], on=["sym", "d"], how="inner")
ZL = np.zeros(N, bool); ZL[j.i.to_numpy()] = True
print("Z2G·L46 rows in store", len(zp), "matched to lake", len(j), f"({len(j)/len(zp)*100:.1f} %)", flush=True)
yr = st.year[day]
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
RET = {f"h{h}": fwd(o, c, tid, h) for h in (5, 10, 20)}
def mkt(r):
    ok = elig & np.isfinite(r); n = np.bincount(day[ok], minlength=nd); s = np.bincount(day[ok], r[ok], minlength=nd)
    return r - np.divide(s, n, out=np.full(nd, np.nan), where=n > 0)[day]
EX = {k: mkt(v) for k, v in RET.items()}
MFE, MAE, FIRST = path(o, hi, lo, tid, 20, 0.10)
U_all = elig & np.isfinite(A)
rk = pd.Series(c * av).where(U_all).groupby(day).rank(ascending=False, method="first").to_numpy(); U_liq = U_all & (rk <= 500)
EDGE = np.zeros(N, bool)
for n_ in [n for n in st.idx if n.startswith("EDGE:")] + ["v4:x_edges_any"]: EDGE[st.atom_rows(n_)] = True
RS = np.asarray(st.dense_arr("C:rs")) == 1; A19 = (A > 0) & (A < 10); ER = EDGE & RS
G = {"Z2G·L46 A1-9 + EDGE + RS": ZL & A19 & ER, "Z2G·L46 A≥10 + EDGE + RS": ZL & (A >= 10) & ER, "Z2G·L46 A=0 + EDGE + RS": ZL & (A <= 0) & ER,
     "Z2G·L46 + EDGE + RS (any A)": ZL & ER, "Z2G·L46 A1-9 + RS, no EDGE": ZL & A19 & RS & ~EDGE, "Z2G·L46 A1-9 + EDGE, no RS": ZL & A19 & EDGE & ~RS,
     "Z2G·L46 A1-9, no EDGE no RS": ZL & A19 & ~EDGE & ~RS, "Z2G·L46 A1-9 (any)": ZL & A19, "EDGE + RS, not Z2G·L46": ER & ~ZL,
     "EDGE + RS all": ER, "all bars": np.ones(N, bool)}
PER = {"2004-21": yr <= 2021, "2022-26": yr >= 2022}
q = lambda x, p: round(float(np.percentile(x, p)), 1)
def stats(m):
    a = np.flatnonzero(m); out = {"n": int(len(a)), "days": int(len(np.unique(day[a]))), "tickers": int(len(np.unique(tid[a])))}
    for k in ("h5", "h10", "h20"):
        r = RET[k][a]; x = EX[k][a]; f = np.isfinite(r) & np.isfinite(x); r, x = r[f], x[f]
        if len(r) < 30: out[k] = None; continue
        w, l = r[r > 0], r[r <= 0]
        out[k] = {"win%": round(float((r > 0).mean() * 100), 1), "PF": round(float(w.sum() / -l.sum()), 2), "mean": round(float(r.mean()), 2),
                  "median": round(float(np.median(r)), 2), "vs_mkt": round(float(x.mean()), 2), "beat_mkt%": round(float((x > 0).mean() * 100), 1)}
        if k == "h20":
            out["h20_years_vs_mkt"] = {int(y): round(float(v), 2) for y, v in pd.Series(x).groupby(yr[a][f]).mean().items()}
            out["h20_years_win"] = {int(y): round(float(v) * 100, 1) for y, v in pd.Series(r > 0).groupby(yr[a][f]).mean().items()}
    u, d, fi = MFE[a], MAE[a], FIRST[a]; f = np.isfinite(u); u, d, fi = u[f], d[f], fi[f]
    if len(u) >= 30:
        out["path20"] = {"up_med": round(float(np.median(u)), 1), "up_p25_p75": [q(u, 25), q(u, 75)], "down_med": round(float(np.median(d)), 1),
                         "down_p25_p75": [q(d, 25), q(d, 75)], "up>=10%": round(float((u >= 10).mean() * 100), 1), "down<=-10%": round(float((d <= -10).mean() * 100), 1),
                         "first+10%": round(float((fi == 1).mean() * 100), 1), "first-10%": round(float((fi == -1).mean() * 100), 1)}
    return out
res = {"name": "Z2G_L46_A_V1", "status": "DESCRIPTIVE", "cells": {}, "note": "A1-9 band chosen post-hoc"}
for un, U in (("liquid500", U_liq), ("all", U_all)):
    for pn, P in PER.items():
        for g, m in G.items():
            res["cells"][f"{un} | {pn} | {g}"] = v = stats(m & U & P)
            h = v.get("h20"); p = v.get("path20", {})
            print(f"{un:9} {pn} {g:30} n={v['n']:7} days={v['days']:5}", h and f"h20 win {h['win%']} PF {h['PF']} mean {h['mean']} med {h['median']} vsM {h['vs_mkt']}",
                  "| h5", v["h5"] and (v["h5"]["win%"], v["h5"]["PF"], v["h5"]["vs_mkt"]), "| h10", v["h10"] and (v["h10"]["win%"], v["h10"]["PF"], v["h10"]["vs_mkt"]),
                  "| path", p.get("up_med"), p.get("down_med"), p.get("first+10%"), p.get("first-10%"), flush=True)
for un in ("liquid500", "all"):
    for g1, g0 in (("Z2G·L46 A1-9 + EDGE + RS", "EDGE + RS, not Z2G·L46"), ("Z2G·L46 A1-9 + EDGE + RS", "Z2G·L46 A≥10 + EDGE + RS"), ("Z2G·L46 + EDGE + RS (any A)", "EDGE + RS, not Z2G·L46")):
        h = {}; l = {}
        for pn in ("2004-21", "2022-26"):
            x = res["cells"][f"{un} | {pn} | {g1}"]; y = res["cells"][f"{un} | {pn} | {g0}"]
            if x.get("h20") and y.get("h20"): h |= x["h20_years_vs_mkt"]; l |= y["h20_years_vs_mkt"]
        dY = {k: round(h[k] - l[k], 2) for k in h if k in l}; res[f"{un} | {g1} minus {g0}"] = dY
        print(un, g1, "−", g0, "| better", sum(v > 0 for v in dY.values()), "/", len(dY), dY, flush=True)
json.dump(res, open(f"{H}/RESULT_EDGE_RS.json", "w"), indent=1, ensure_ascii=False); print("wrote")
