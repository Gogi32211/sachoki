"""EDGE_DIST_V1 — the sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/edge_dist_v1/test.py <seal16>"""
import hashlib
import json
import os
import sys
import time

H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, verdict_v2  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]


def frame(first, last):
    bk = Book21(first=first, last=last)
    Dd = pd.read_parquet(f"{H}/data/dist.parquet")
    assert len(Dd) == bk.n and (Dd.ticker.to_numpy() == bk.tk).all() and (Dd.d.to_numpy() == bk.D).all()
    dist = Dd.dist.to_numpy(float)
    same = np.r_[False, bk.tk[1:] == bk.tk[:-1]]
    prevd = np.r_[np.nan, dist[:-1]]; prevd[~same] = np.nan
    el = bk.ok & np.isfinite(bk.A2)
    ended = np.zeros(bk.n, bool); ended[el] = (np.flatnonzero(el) + 61) >= bk.ends_of[el]
    return bk, dist, prevd, el, ended


def desc(bk, x, m, ended):
    ix = np.flatnonzero(m)
    if len(ix) == 0:
        return {"n": 0}
    xx = x[ix]; ne = ~ended[ix]
    return {"n": int(len(ix)), "days": int(len(np.unique(bk.D[ix]))), "tickers": int(len(np.unique(bk.tk[ix]))),
            "mean": round(float(np.mean(xx)), 3), "median": round(float(np.median(xx)), 3),
            "ended_share": round(float(ended[ix].mean()), 3), "mean_not_ended": round(float(np.mean(xx[ne])), 3) if ne.any() else None,
            "median_not_ended": round(float(np.median(xx[ne])), 3) if ne.any() else None,
            "atr_pct_median": round(float(np.nanmedian(bk.atrp[ix]) * 100), 2),
            "bands": {b: round(float(np.mean(xx[bk.band[ix] == i])), 3) for i, b in enumerate(("$8-21", "$21-89", "$89+")) if (bk.band[ix] == i).any()}}


def day_demean(bk, A, arm, base):
    """x = A2 of arm rows − the same date's mean A2 over base rows (arm rows on dates without base dropped)."""
    bm = pd.Series(A[base]).groupby(bk.D[base]).mean()
    ia = np.flatnonzero(arm); ref = bm.reindex(bk.D[ia]).to_numpy()
    keep = np.isfinite(ref); x = np.full(bk.n, np.nan); x[ia[keep]] = A[ia[keep]] - ref[keep]
    return x


bk, dist, prevd, el, ended = frame("2004-01-02", "2021-09-30")
log("frame", bk.n, "eligible", int(el.sum()), "dist share", round(float(np.nanmean(dist)), 4))
F = pd.read_parquet(f"{ROOT}/research_out/edge_hist_v1/fires.parquet")
setups_of = F.groupby(["ticker", "d"]).setup.agg(lambda s: sorted(set(s)))
U = setups_of.index.to_frame(index=False)
r = bk.rows_of("series", U.ticker.to_numpy(), U.d.to_numpy())
log("fire-days", len(U), "joined", int((r >= 0).sum()))
EDGE = np.zeros(bk.n, bool); EDGE[r[r >= 0]] = True
W = {w: np.zeros(bk.n, bool) for w in ("MINE", "VERIFY")}
for w, (lo, hi) in ((w, WIN[w]) for w in ("MINE", "VERIFY")):
    W[w][el] = bk.in_window(np.flatnonzero(el), lo, hi)
INW = W["MINE"] | W["VERIFY"]
A = bk.A2
res = {"spec": f"seal {SEAL}", "sizes": {"edge_fire_days_eligible": int((EDGE & INW).sum()), "dist_prev_bars_eligible": int((INW & (prevd == 1)).sum())},
       "tests": {}, "descriptive": {}}

arm1 = EDGE & INW & (prevd == 1); base1 = EDGE & INW & (prevd == 0)
x1 = day_demean(bk, A, arm1, base1)
arm2 = INW & (prevd == 1)
x2 = np.where(arm2, A, np.nan)
for name, x in (("H1", x1), ("H2", x2)):
    m = np.isfinite(x)
    mine = float(np.mean(x[m & W["MINE"]])) if (m & W["MINE"]).any() else np.nan
    ver = float(np.mean(x[m & W["VERIFY"]])) if (m & W["VERIFY"]).any() else np.nan
    stop = not (mine <= -0.25)
    ix = np.flatnonzero(m)
    v = verdict_v2(x[ix], bk.D[ix], bk.tk[ix], ALPHA, mine_sign=mine, side=-1)
    v["verdict"] = v["verdict"] if (not stop and np.sign(ver) == -1) else ("STOP" if stop else "NULL")
    yy = pd.Series(x[ix]).groupby(pd.Series(bk.D[ix]).str[:4]).mean().round(2).to_dict()
    res["tests"][name] = {**v, "first_test_MINE": round(mine, 3), "VERIFY": round(ver, 3), "STOP": bool(stop), "by_year": yy,
                          "desc": desc(bk, x, m, ended)}
    log(name, json.dumps({k: res["tests"][name][k] for k in ("n", "mean", "first_test_MINE", "VERIFY", "block_bound", "day_bound", "years_sign", "max_year_share", "unique_days", "tickers", "verdict")}))

# descriptive
DS = res["descriptive"]
DS["edge_all"] = desc(bk, A, EDGE & INW, ended)
DS["edge_arm_raw_A2"] = desc(bk, A, arm1, ended)
DS["edge_base_raw_A2"] = desc(bk, A, base1, ended)
DS["edge_same_bar_dist_raw_A2"] = desc(bk, A, EDGE & INW & (dist == 1), ended)
DS["all_bars_dist_prev_raw_A2"] = desc(bk, A, arm2, ended)
DS["all_bars_raw_A2"] = desc(bk, A, INW, ended)
ia = np.flatnonzero(arm1)
st = pd.Series([s for i in ia for s in setups_of.get((bk.B.series.iat[i], bk.D[i]), [])]).value_counts().head(15).to_dict() if len(ia) else {}
DS["arm_setups_top"] = st
del bk
# HOLDOUT 2021-26 (descriptive): Edge = v4 key uf_edge_any
bk, dist, prevd, el, ended = frame("2021-07-01", "2026-10-28")
S = pd.read_parquet(f"{ROOT}/data/v4_signals.parquet", columns=["ticker", "date", "v4_keys"])
S = S[S.v4_keys.fillna("").str.contains(r"(?:^| )uf_edge_any(?: |$)", regex=True)]
r = bk.rows_of("sym", S.ticker.to_numpy(), S.date.to_numpy())
E2 = np.zeros(bk.n, bool); E2[r[r >= 0]] = True
HW = np.zeros(bk.n, bool); HW[el] = bk.in_window(np.flatnonzero(el), "2021-07-01", "2026-07-31")
a1, b1 = E2 & HW & (prevd == 1), E2 & HW & (prevd == 0)
xh = day_demean(bk, bk.A2, a1, b1)
DS["HOLDOUT_2021_26"] = {"H1_x": desc(bk, xh, np.isfinite(xh), ended), "H2_x": desc(bk, bk.A2, HW & (prevd == 1), ended),
                         "edge_base_raw_A2": desc(bk, bk.A2, b1, ended)}
log("holdout", json.dumps(DS["HOLDOUT_2021_26"]["H1_x"]))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done")
