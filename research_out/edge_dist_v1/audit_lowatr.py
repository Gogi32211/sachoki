"""EDGE_DIST_V1 post-hoc audit (descriptive; the sealed verdict is in RESULT.json). The arm's median ATR is 0.54 %/day and 62 %
of its events sit in series that end within 60 bars (pinned deal targets). Is DIST-TR anything more than 'ultra-low ATR'?
Contrast: the arm vs NON-DIST bars in the same fine ATR bin (0.1 %-wide bins of ATR14/close, 2004-21 MINE+VERIFY), pooled and
per year; also the low-ATR population itself.
usage: backend/.venv/bin/python research_out/edge_dist_v1/audit_lowatr.py"""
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
el = bk.ok & np.isfinite(bk.A2)
INW = np.zeros(bk.n, bool)
for w in ("MINE", "VERIFY"):
    INW[el] |= bk.in_window(np.flatnonzero(el), *WIN[w])
ended = np.zeros(bk.n, bool); ended[INW] = (np.flatnonzero(INW) + 61) >= bk.ends_of[INW]
F = pd.read_parquet(f"{ROOT}/research_out/edge_hist_v1/fires.parquet")[["ticker", "d"]].drop_duplicates()
r = bk.rows_of("series", F.ticker.to_numpy(), F.d.to_numpy()); EDGE = np.zeros(bk.n, bool); EDGE[r[r >= 0]] = True
abin = np.floor(bk.atrp * 1000).astype(np.int64)            # 0.1 % bins


def contrast(arm, pool):
    """x = A2(arm) − mean A2 of the pool's non-DIST rows in the same 0.1 % ATR bin."""
    base = pool & (prevd == 0)
    bm = pd.Series(bk.A2[base]).groupby(abin[base]).mean()
    ia = np.flatnonzero(arm); ref = bm.reindex(abin[ia]).to_numpy(); ok = np.isfinite(ref); ia, ref = ia[ok], ref[ok]
    x = bk.A2[ia] - ref; y = pd.Series(bk.D[ia]).str[:4]
    ne = ~ended[ia]
    return {"n": int(len(x)), "mean": round(float(x.mean()), 3), "median": round(float(np.median(x)), 3),
            "mean_not_ended": round(float(x[ne].mean()), 3), "median_not_ended": round(float(np.median(x[ne])), 3),
            "years_neg": f"{int((pd.Series(x).groupby(y.values).mean() < 0).sum())}/{y.nunique()}",
            "by_year": pd.Series(x).groupby(y.values).mean().round(2).to_dict()}


out = {"H1_arm_vs_same_ATR_edge": contrast(EDGE & INW & (prevd == 1), EDGE & INW),
       "H2_arm_vs_same_ATR_all": contrast(INW & (prevd == 1), INW)}
for lo, hi in ((0, 0.01), (0.01, 0.02)):
    m = INW & (bk.atrp >= lo) & (bk.atrp < hi)
    out[f"atr_{lo:.2f}-{hi:.2f}"] = {"n": int(m.sum()), "dist_prev_share": round(float(np.nanmean(prevd[m] == 1)), 3),
                                     "A2_nondist": round(float(np.nanmean(bk.A2[m & (prevd == 0)])), 3), "A2_dist": round(float(np.nanmean(bk.A2[m & (prevd == 1)])), 3),
                                     "ended_nondist": round(float(ended[m & (prevd == 0)].mean()), 3), "ended_dist": round(float(ended[m & (prevd == 1)].mean()), 3)}
json.dump(out, open(f"{H}/AUDIT_LOWATR.json", "w"), indent=1, default=str)
print(json.dumps(out, indent=1, default=str))
