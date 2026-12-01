"""Descriptive check of the frozen arrow rule on 2004-26 (in-sample for the atom choice — not evidence)."""
import os, sys
import numpy as np, pandas as pd
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); sys.path[:0] = [H, "/Users/sachoki/Desktop/sachoki-desktop/backend"]
from analytics import paths
from analytics.engine import Store
import arrows
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64); nd = len(st.days); yr = st.year[day]
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["open", "close", "avg_vol_20d"]); o, c, av = (Bx[k].to_numpy(float) for k in ("open", "close", "avg_vol_20d")); del Bx
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
r20 = fwd(o, c, tid, 20); U = elig & np.isfinite(r20)
n_ = np.bincount(day[U], minlength=nd); s_ = np.bincount(day[U], r20[U], minlength=nd); EX = r20 - np.divide(s_, n_, out=np.full(nd, np.nan), where=n_ > 0)[day]
rk = pd.Series(c * av).where(U).groupby(day).rank(ascending=False, method="first").to_numpy(); UL = U & (rk <= 500)
A = arrows.compute(st, paths)
r = A.row.to_numpy(); era = np.where(yr[r] <= 2012, "04-12", np.where(yr[r] <= 2021, "13-21", "22-26"))
nu = np.minimum(A.n_up.to_numpy(), 5); ndn = np.minimum(A.n_dn.to_numpy(), 8)
for un, UU in (("all", U), ("liquid500", UL)):
    m = UU[r]
    for lab, arr, top in (("n_dn", ndn, 8), ("n_up (n_dn<=1)", np.where(ndn <= 1, nu, -1), 5)):
        print(f"\n{un} · {lab}: share / h20 vs mkt / win% by era")
        for v in range(0, top + 1):
            cells = []
            for e in ("04-12", "13-21", "22-26"):
                k = m & (arr == v) & (era == e); x = EX[r[k]]; rr = r20[r[k]]
                cells.append(f"{k.sum() / max((m & (era == e)).sum(), 1) * 100:4.1f}% {x.mean():+.2f} {(rr > 0).mean() * 100:.0f}%" if k.sum() >= 100 else "    n<100     ")
            print(f"  {v}{'+' if v == top else ' '}  " + " | ".join(cells))
