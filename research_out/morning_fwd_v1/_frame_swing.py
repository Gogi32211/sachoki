"""PIVOT_LTF_V2 — sealed test (code adapted from FAKE_BREAK_LTF_V2/test.py). usage (repo root):
    nice -n 10 backend/.venv/bin/python research_out/pivot_ltf_v2/test.py <seal16> > research_out/pivot_ltf_v2/test.out 2>&1"""
import hashlib, json, os, sys, time
H = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "pivot_ltf_v2"); RO = os.path.dirname(H)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
sha = lambda p: hashlib.sha256(open(p, "rb").read()).hexdigest()[:16]
assert sha(f"{RO}/pivot_ltf_v1/data/events.parquet") == "a5a2a7c3b3beeb77", "inputs changed"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
from book2 import Book21, block_bound, day_bound
SPEC = json.load(open(f"{H}/spec.json")); WIN = {k: v for k, v in SPEC["windows"].items() if k != "purge"}
ALPHA = SPEC["tests"]["alpha"]; BAR = 0.19; FT = {"H1_pp": 3.0, "H2_pp": -5.0}
DQ = [0.12, 0.25, 0.43, 0.72]; DPQ = [1.7, 2.31]; BQ = [3, 5]
FEATS = {"vol_last_hour": 1, "vol_first_hour": -1, "last_hour": 1, "first_hour": -1, "t_extreme": 1, "max_beyond": -1}
rng = np.random.default_rng(SPEC["seed"])
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)

bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk
o, c = np.asarray(bk.o, float), np.asarray(bk.c, float); E_ = bk.ends_of; idx = np.arange(n)
ended = D[E_ - 1] < "2026-10-01"
valid = bk.ok & (idx + 1 < E_) & ((idx + 20 < E_) | ended)
jj = np.minimum(idx + 20, E_ - 1)
h20 = np.where(valid, (c[jj] / o[np.minimum(idx + 1, n - 1)] - 1) * 100, np.nan)
m_ = bk.ok & np.isfinite(h20); MK = pd.Series(h20[m_]).groupby(D[m_]).mean().reindex(D).to_numpy()
st_ = np.r_[np.nan, np.abs(np.diff(np.log(np.where(c > 0, c, np.nan))))]; st_[np.r_[True, tk[1:] != tk[:-1]]] = np.nan
cb = np.r_[0, np.cumsum(np.nan_to_num(st_, nan=0) > 0.35)]
log("frame ready")

X = pd.read_parquet(f"{RO}/pivot_ltf_v1/data/events.parquet")
X = X[X.nbins.notna()].reset_index(drop=True)
r = X.row.to_numpy(np.int64)
assert (D[r] == X.d.to_numpy()).all() and (tk[r] == X.tk.to_numpy()).all(), "break rows do not align with Book21"
s = np.where(X.up.to_numpy(bool), 1.0, -1.0)
kk = np.full(len(X), 99); Pv = X.P.to_numpy(); upv = X.up.to_numpy(bool)
for i in range(len(X)):
    t = r[i]
    for j in range(1, 6):
        if t + j >= E_[t]: break
        if (c[t + j] <= Pv[i]) if upv[i] else (c[t + j] >= Pv[i]): kk[i] = j; break
X["k"] = kk
X["SM"] = s * (h20[r] - MK[r]); X["RAW"] = s * h20[r]
same1 = (r + 1 < E_[r]); ct1 = np.where(same1, c[np.minimum(r + 1, n - 1)], np.nan)
P1030 = X.NEXT_raw_1030.to_numpy(float) * ct1 / X.NEXT_raw_last.to_numpy(float)
R1030 = np.where(valid[r] & np.isfinite(P1030), (c[jj[r]] / P1030 - 1) * 100, np.nan)
X["S1030"] = s * (R1030 - MK[r]); X["RAW1030"] = s * R1030
X["fake"] = (X.k <= 5).astype(float)
seam = (cb[np.minimum(r + 22, n)] - cb[np.maximum(r - 20, 0)]) > 0
U = (X.nbins >= 20) & (np.abs(np.log(X.basis)) < 0.02) & bk.ok[r] & ~seam & np.isfinite(X.SM)
X = X[U.to_numpy()].reset_index(drop=True); r = X.row.to_numpy(np.int64)
X["cell"] = X.up.astype(int) * 1000 + np.digitize(X.dist, DQ) * 100 + np.digitize(X.depth, DPQ) * 10 + np.digitize(X.back_bars, BQ)
X["end"] = D[jj[r]]
X["band"] = np.where(X.close < 21, "<21", np.where(X.close < 89, "21-89", ">=89"))
log("breaks in the universe", len(X), "| up / down", int(X.up.sum()), int((~X.up).sum()))


