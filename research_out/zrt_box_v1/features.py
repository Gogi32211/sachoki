"""ZRT_BOX_V1 — features only (NO outcomes). Lake frame (row i == bars_1d row i == lake atom row i). For L = 30 / 40 / 50 writes
data/pos{L}.npy int8 per lake row: -1 no BOX · 0 lower third · 1 middle · 2 upper third — the backend/box_range.py definition
(range 15-35 %, >= 90 % closes > EMA50, EMA50 rising, EMA50 adjust=False, > 100 chain bars first).
usage: backend/.venv/bin/python research_out/zrt_box_v1/features.py"""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.abspath(os.path.join(H, "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd
from numba import njit
from analytics import paths
from analytics.engine import Store

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
st = Store.get(); assert st.built == "2026-11-07T15:59:15", st.built
B = pd.read_parquet(paths.BARS, columns=["ticker", "high", "low", "close"]); assert len(B) == st.N
gid = np.asarray(st.tid).astype(np.int64); assert (pd.factorize(B.ticker)[0] == gid).all()
h, l, c = (B[k].to_numpy(np.float64) for k in ("high", "low", "close")); del B


@njit(cache=True)
def pos_of(h, l, c, gid, L):
    n = len(c); a = 2.0 / 51.0; e50 = np.full(n, np.nan); cnt = np.zeros(n, np.int64); e = 0.0; k = 0
    for i in range(n):
        if i == 0 or gid[i] != gid[i - 1]:
            e = c[i]; k = 0
        else:
            e = a * c[i] + (1 - a) * e
        k += 1; cnt[i] = k
        if k > 100:
            e50[i] = e
    out = np.full(n, -1, np.int8)
    for t in range(n):
        if cnt[t] < 100 + L or not (e50[t] == e50[t]) or not (e50[t - L] == e50[t - L]):
            continue
        s = t - L + 1; H_ = -1e18; L_ = 1e18; above = 0
        for j in range(s, t + 1):
            if h[j] > H_: H_ = h[j]
            if l[j] < L_: L_ = l[j]
            if c[j] > e50[j]: above += 1
        if L_ <= 0 or not (above >= 0.9 * L and e50[t] > e50[t - L]):
            continue
        rg = H_ / L_ - 1
        if rg < 0.15 or rg > 0.35:
            continue
        f = (c[t] - L_) / (H_ - L_)
        out[t] = 0 if f <= 1.0 / 3.0 else (2 if f >= 2.0 / 3.0 else 1)
    return out


for L in (40, 30, 50):
    p = pos_of(h, l, c, gid, L); np.save(f"{H}/data/pos{L}.npy", p)
    log("L", L, "box share", round(float((p >= 0).mean()), 4), "lower", round(float((p == 0).mean()), 4))
for nm in ("EDGE:Zone-Retest", "EDGEP:ZRT"):
    r = np.asarray(st.atom_rows(nm)); p = np.load(f"{H}/data/pos40.npy")[r]
    print(nm, len(r), "box L/M/U", int((p == 0).sum()), int((p == 1).sum()), int((p == 2).sum()))
