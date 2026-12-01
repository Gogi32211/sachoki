"""A_EDGE_RS max-up / max-down within 20 days (user 2026-12-01). DESCRIPTIVE. Entry open t+1; over bars t+1..t+20:
MFE = max high / entry − 1, MAE = min low / entry − 1; first touch of +10 % vs −10 % (same bar touching both = 'both same bar').
Groups as run_rs.py (A ≥ 20 · EDGE any · RS = lake C:rs 1), liquid-500 point-in-time + full eligible, 2004-21 vs 2022-26."""
import os, sys, json
import numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64)
z = np.load(f"{ROOT}/research_out/row_score3/data_scores_freeze_v3.npz"); el = z["el"]
A = np.full(N, np.nan); A[el] = z["A"].astype(float)
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["open", "high", "low", "close", "avg_vol_20d"])
o, hi, lo, c, av = (Bx[k].to_numpy(float) for k in ("open", "high", "low", "close", "avg_vol_20d")); del Bx
yr = np.array([int(x[:4]) for x in st.days])[day]
@njit(cache=False)
def path(o, hi, lo, tid, h, t):
    n = len(o); mfe = np.full(n, np.nan); mae = np.full(n, np.nan); first = np.full(n, -9, np.int8)
    for i in range(n - h):
        if tid[i + h] != tid[i] or o[i + 1] <= 0: continue
        e = o[i + 1]; mx = -1e9; mn = 1e9; f = 0
        for j in range(i + 1, i + h + 1):
            up = hi[j] / e - 1; dn = lo[j] / e - 1
            if up > mx: mx = up
            if dn < mn: mn = dn
            if f == 0:
                if up >= t and dn <= -t: f = 2
                elif up >= t: f = 1
                elif dn <= -t: f = -1
        mfe[i] = mx * 100; mae[i] = mn * 100; first[i] = f
    return mfe, mae, first
MFE, MAE, FIRST = path(o, hi, lo, tid, 20, 0.10)
EDGE = np.zeros(N, bool)
for n_ in [n for n in st.idx if n.startswith("EDGE:")] + ["v4:x_edges_any"]: EDGE[st.atom_rows(n_)] = True
RS = np.asarray(st.dense_arr("C:rs")) == 1; hiA = A >= 20
U_all = elig & np.isfinite(A) & np.isfinite(MFE)
rk = pd.Series(c * av).where(U_all).groupby(day).rank(ascending=False, method="first").to_numpy(); U_liq = U_all & (rk <= 500)
G = {"A≥20 + EDGE + RS": hiA & EDGE & RS, "EDGE + RS, A<20": EDGE & RS & ~hiA, "A≥20 + EDGE, no RS": hiA & EDGE & ~RS,
     "EDGE, no RS, A<20": EDGE & ~RS & ~hiA, "A≥20 + RS, no EDGE": hiA & RS & ~EDGE, "all bars": np.ones(N, bool)}
PER = {"2004-21": yr <= 2021, "2022-26": yr >= 2022}
q = lambda x, p: round(float(np.percentile(x, p)), 1)
res = {}
for un, U in (("liquid500", U_liq), ("all", U_all)):
    for pn, P in PER.items():
        for g, m in G.items():
            a = np.flatnonzero(m & U & P); u, d, f = MFE[a], MAE[a], FIRST[a]
            res[f"{un} | {pn} | {g}"] = v = {"n": int(len(a)),
                "max_up_mean": round(float(u.mean()), 1), "max_up_median": round(float(np.median(u)), 1), "max_up_p25_p75": [q(u, 25), q(u, 75)],
                "max_down_mean": round(float(d.mean()), 1), "max_down_median": round(float(np.median(d)), 1), "max_down_p25_p75": [q(d, 25), q(d, 75)],
                "up>=10%": round(float((u >= 10).mean() * 100), 1), "up>=20%": round(float((u >= 20).mean() * 100), 1),
                "down<=-10%": round(float((d <= -10).mean() * 100), 1), "down<=-20%": round(float((d <= -20).mean() * 100), 1),
                "first +10%": round(float((f == 1).mean() * 100), 1), "first -10%": round(float((f == -1).mean() * 100), 1),
                "neither": round(float((f == 0).mean() * 100), 1), "both same bar": round(float((f == 2).mean() * 100), 1)}
            print(un, pn, g, v, flush=True)
json.dump(res, open(f"{H}/RESULT_MFE.json", "w"), indent=1, ensure_ascii=False); print("wrote")
