"""EDGE_DIST_V1 post-hoc audit 2 (descriptive): overlap with the LIVE 📌 gate_pinned (brain/live.py: (max − min of the last 20
closes) / close ≤ 3 % and ATR14 / close ≤ 1.5 %, on the fire bar). What does DIST-TR(t−1) add to an Edge fire that is NOT pinned?
usage: backend/.venv/bin/python research_out/edge_dist_v1/audit_pinned.py"""
import json
import os
import sys

H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402

SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]
bk = Book21(first="2004-01-02", last="2021-09-30")
dist = pd.read_parquet(f"{H}/data/dist.parquet").dist.to_numpy(float)
same = np.r_[False, bk.tk[1:] == bk.tk[:-1]]
prevd = np.r_[np.nan, dist[:-1]]; prevd[~same] = np.nan
c = pd.Series(bk.c); g = pd.Series(bk.tk)
rng = (c.groupby(g).rolling(20, min_periods=20).max().reset_index(level=0, drop=True) -
       c.groupby(g).rolling(20, min_periods=20).min().reset_index(level=0, drop=True)).sort_index().to_numpy() / bk.c
PIN = (rng <= 0.03) & (bk.atrp <= 0.015)
el = bk.ok & np.isfinite(bk.A2)
INW = np.zeros(bk.n, bool)
for w in ("MINE", "VERIFY"):
    INW[el] |= bk.in_window(np.flatnonzero(el), *WIN[w])
F = pd.read_parquet(f"{ROOT}/research_out/edge_hist_v1/fires.parquet")[["ticker", "d"]].drop_duplicates()
r = bk.rows_of("series", F.ticker.to_numpy(), F.d.to_numpy()); EDGE = np.zeros(bk.n, bool); EDGE[r[r >= 0]] = True
E = EDGE & INW
bm = pd.Series(bk.A2[E & (prevd == 0) & ~PIN]).groupby(bk.D[E & (prevd == 0) & ~PIN]).mean()   # clean base: not DIST, not pinned


def d(m):
    ia = np.flatnonzero(m); ref = bm.reindex(bk.D[ia]).to_numpy(); ok = np.isfinite(ref); x = bk.A2[ia[ok]] - ref[ok]
    y = pd.Series(bk.D[ia[ok]]).str[:4]
    return {"n": int(len(x)), "mean": round(float(x.mean()), 3) if len(x) else None, "median": round(float(np.median(x)), 3) if len(x) else None,
            "years_neg": f"{int((pd.Series(x).groupby(y.values).mean() < 0).sum())}/{y.nunique()}", "atr_med": round(float(np.median(bk.atrp[ia]) * 100), 2) if len(ia) else None}


out = {"edge_fire_days": int(E.sum()), "pinned_share_of_DIST_arm": round(float(PIN[E & (prevd == 1)].mean()), 3),
       "DIST_share_of_pinned": round(float((prevd[E & PIN] == 1).mean()), 3),
       "arm_DIST_and_PINNED": d(E & (prevd == 1) & PIN), "arm_DIST_not_PINNED": d(E & (prevd == 1) & ~PIN),
       "PINNED_not_DIST": d(E & (prevd != 1) & PIN), "neither": d(E & (prevd == 0) & ~PIN)}
json.dump(out, open(f"{H}/AUDIT_PINNED.json", "w"), indent=1)
print(json.dumps(out, indent=1))
