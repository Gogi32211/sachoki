"""CODE_LEVEL_CLUSTER_BASE_V1 — features only. Adds ONE flag to the rows of CODE_LEVEL_CLUSTER_V1 (same events, same ordinary rows, same Book21 frame):
BASE at t (the Coil-Floor base definition, fixed before any outcome): the range of the last 25 bars, (max high - min low over t-24 … t) / close[t], is <= 0.20 (the "tight" Coil-Floor base; 0.35 covered 76 % of all rows and filtered nothing — changed before any outcome was read),
and NO new 60-bar low was made in the last 10 bars: min low over t-9 … t > min low over t-59 … t-10.   Bars t-59 … t are inside the series (rows have >= 60 bars).
→ data/base.parquet (row, base), data/meta.json.   usage (repo root): taskpolicy -t2 -l2 nice -n 10 backend/.venv/bin/python research_out/code_level_cluster_base_v1/features.py"""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
R = pd.read_parquet(f"{RO}/code_level_cluster_v1/data/rows.parquet", columns=["row", "sym", "d", "ev_core", "ev_all", "ev_allonly", "ctrl", "codectl", "sl_core"])
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; h, l, c = bk.h, bk.l, bk.c
row = R.row.to_numpy(np.int64)
assert (bk.B.sym.to_numpy()[row].astype(str) == R.sym.to_numpy()).all() and (bk.D.astype(str)[row] == R.d.to_numpy()).all(), "rows do not match the frame"
rm = lambda x, w, fn: getattr(pd.Series(x).rolling(w, min_periods=w), fn)().to_numpy()
hi25, lo25 = rm(h, 25, "max"), rm(l, 25, "min"); lo10 = rm(l, 10, "min"); lo50 = rm(l, 50, "min")
with np.errstate(invalid="ignore", divide="ignore"):
    rng25 = (hi25[row] - lo25[row]) / c[row]
base = (rng25 <= 0.20) & (lo10[row] > lo50[row - 10])
pd.DataFrame({"row": row.astype(np.int32), "base": base}).to_parquet(f"{H}/data/base.parquet", index=False)
yr = R.d.str[:4].astype(int); per = np.where(yr <= 2012, "2004-12", np.where(yr <= 2021, "2013-21", "2022-26"))
cn = lambda s: {p_: int((s & (per == p_)).sum()) for p_ in ("2004-12", "2013-21", "2022-26")}
ec = R.ev_core.to_numpy(bool); sl = R.sl_core.to_numpy()
M = {"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "base_share_of_rows_%": round(100 * float(base.mean()), 2), "ev_core_in_base": cn(ec & base), "ev_core_in_base_share_%": round(100 * float((ec & base).sum() / ec.sum()), 1),
     "rising_in_base": int((ec & base & (sl == 1)).sum()), "falling_in_base": int((ec & base & (sl == -1)).sum()), "ctrl_in_base": cn(R.ctrl.to_numpy(bool) & base), "codectl_in_base": cn(R.codectl.to_numpy(bool) & base),
     "ev_core_in_base_tickers": int(pd.Series(bk.tk[row][ec & base]).nunique()), "ev_core_in_base_days": int(R.d[ec & base].nunique())}
json.dump(M, open(f"{H}/data/meta.json", "w"), indent=1); print(json.dumps(M, indent=1))
# brute-force check of the flag on 3 random series
rng = np.random.default_rng(1); st = np.r_[bk.starts, n]; bad = 0
for s_ in rng.choice(len(bk.starts), 3, replace=False):
    a, b_ = st[s_], st[s_ + 1]
    for t in range(a + 60, b_, 37):
        r25 = (h[t - 24:t + 1].max() - l[t - 24:t + 1].min()) / c[t]; bb = (r25 <= 0.20) and (l[t - 9:t + 1].min() > l[t - 59:t - 9].min())
        i = np.flatnonzero(row == t)
        if len(i) and bool(base[i[0]]) != bb: bad += 1
log("brute-force mismatches", bad, "done")
