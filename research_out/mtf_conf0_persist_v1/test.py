"""MTF_CONF0_PERSIST_V1 — the sealed test (spec.json / SPEC.md). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/mtf_conf0_persist_v1/test.py <seal16> [--forward]"""
import hashlib
import json
import os
import sys
import time

H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]
assert len(sys.argv) > 1 and SEAL == sys.argv[1], f"seal mismatch: spec hashes to {SEAL}"
FWD = "--forward" in sys.argv
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound, day_bound  # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
SPEC = json.load(open(f"{H}/spec.json")); WIN = SPEC["windows"]; ALPHA = SPEC["tests"]["alpha"]
WNAMES = ("FORWARD",) if FWD else ("MINE", "VERIFY")

F = pd.read_parquet(f"{H}/data/conf.parquet").sort_values(["ticker", "date"]).reset_index(drop=True)
tk = F.ticker.to_numpy(); dt = pd.to_datetime(F.date).to_numpy()
same = np.r_[False, (tk[1:] == tk[:-1]) & ((dt[1:] - dt[:-1]) <= np.timedelta64(7, "D"))]
p1 = np.where(same, np.arange(len(F)) - 1, -1); p2 = np.where(p1 >= 0, p1[np.maximum(p1, 0)], -1); p2[p1 < 0] = -1
conf = F.conf.to_numpy(float); cov = F["cov"].to_numpy(bool)
at = lambda a, ix: np.where(ix >= 0, a[np.maximum(ix, 0)], np.nan if a.dtype.kind == "f" else False)
c0, c1, c2 = conf, at(conf, p1), at(conf, p2)
cv = cov & at(cov, p1).astype(bool) & at(cov, p2).astype(bool)
defined = np.isfinite(c0) & np.isfinite(c1) & np.isfinite(c2)

bk = Book21(first="2021-07-01", last="2027-12-31" if FWD else "2026-10-28")
r = bk.rows_of("sym", tk, F.date.to_numpy()); okr = r >= 0
el = np.zeros(len(F), bool); el[okr] = bk.ok[r[okr]] & np.isfinite(bk.A2[r[okr]])
ATRP = np.full(len(F), np.nan); ATRP[okr] = bk.atrp[r[okr]]
ENDED = np.zeros(len(F), bool); ENDED[el] = (r[el] + 61) >= bk.ends_of[r[el]]
DV = np.full(len(F), np.nan); DV[okr] = bk.c[r[okr]] * bk.B.avg_vol_20d.to_numpy(float)[r[okr]]
A2 = np.full(len(F), np.nan); A2[el] = bk.A2[r[el]]
DAY = np.full(len(F), "", object); DAY[el] = bk.D[r[el]]
BAND = np.full(len(F), -1); BAND[el] = bk.band[r[el]]
BASEU = el & (ATRP <= 0.10) & ~ENDED
U = BASEU & cv & defined
P3 = U & (c0 == 0) & (c1 == 0) & (c2 == 0)
S1 = U & (c0 == 0) & (c1 >= 1)
Q3 = U & (c0 >= 1)
UNCOV0 = BASEU & ~cov & (c0 == 0)            # descriptive: the coverage proxy
COV13 = BASEU & cov & (c0 >= 1)
W = {}; A2w = np.full(len(F), np.nan); CELL = np.full(len(F), -1)
for w in WNAMES:
    m = np.zeros(len(F), bool); m[el] = bk.in_window(r[el], *WIN[w]); W[w] = m
    mu = m & U
    lo, hi = np.quantile(A2[mu], [0.01, 0.99])
    mm = m & BASEU
    A2w[mm] = np.clip(A2[mm], lo, hi)
    qd = np.quantile(DV[mu], [0.2, 0.4, 0.6, 0.8]); qa = np.quantile(ATRP[mu], np.arange(1, 10) / 10)
    CELL[mm] = np.searchsorted(qd, DV[mm], side="right") * 10 + np.searchsorted(qa, ATRP[mm], side="right")
INW = np.zeros(len(F), bool)
for w in WNAMES:
    INW |= W[w]
log("universe U", int((U & INW).sum()), "P3", int((P3 & INW).sum()), "S1", int((S1 & INW).sum()), "Q3", int((Q3 & INW).sum()),
    "uncovered conf0", int((UNCOV0 & INW).sum()))


def contrast(arm, base):
    x = np.full(len(F), np.nan)
    for w in WNAMES:
        b = base & W[w]; a = np.flatnonzero(arm & W[w])
        bm = pd.Series(A2w[b]).groupby(CELL[b]).mean()
        ref = bm.reindex(CELL[a]).to_numpy(); ok = np.isfinite(ref)
        x[a[ok]] = A2w[a[ok]] - ref[ok]
    return x


def summary(x):
    m = np.isfinite(x); ix = np.flatnonzero(m); xx = x[ix]; d = DAY[ix]
    if len(xx) == 0:
        return {"n": 0}
    y = pd.Series(xx).groupby(pd.Series(d).str[:4].values).agg(["mean", "size"])
    rec = {"n": int(len(xx)), "mean": round(float(xx.mean()), 3), "median": round(float(np.median(xx)), 3),
           "block_bound": round(block_bound(xx, d, ALPHA, -1), 3), "day_bound": round(day_bound(xx, d, ALPHA, -1), 3),
           "day_bound_05": round(day_bound(xx, d, 0.05, -1), 3),
           "days": int(len(np.unique(d))), "tickers": int(len(np.unique(tk[ix]))),
           "by_window": {w: round(float(np.mean(x[m & W[w]])), 3) if (m & W[w]).any() else None for w in WNAMES},
           "by_year": y["mean"].round(2).to_dict(), "n_by_year": y["size"].to_dict(),
           "bands": {b_: round(float(xx[BAND[ix] == i].mean()), 2) for i, b_ in enumerate(("$8-21", "$21-89", "$89+")) if (BAND[ix] == i).any()},
           "dv_quintile": {int(q): round(float(v), 2) for q, v in pd.Series(xx).groupby(CELL[ix] // 10).mean().items()}}
    return rec


res = {"spec": f"seal {SEAL}", "mode": "FORWARD" if FWD else "RETROSPECTIVE", "tests": {}, "descriptive": {}}
for name, base in (("H1", S1), ("H2", Q3)):
    s = summary(contrast(P3, base))
    if FWD:
        v = "CONFIRMED" if (s.get("n", 0) >= 150 and s["mean"] <= -0.5 and s["day_bound_05"] < 0) else "NOT_CONFIRMED"
        s["verdict"] = v
    else:
        mine = s["by_window"]["MINE"]; ver = s["by_window"]["VERIFY"]
        stop = not (mine is not None and mine <= -0.5)
        yrs = sum(1 for yv, nv in zip(s["by_year"].items(), s["n_by_year"].values()) if yv[0] >= "2022" and yv[1] < 0)
        ok = (not stop and s["mean"] <= -0.5 and s["block_bound"] < 0 and mine < 0 and ver is not None and ver < 0 and s["median"] < 0
              and yrs >= 4 and s["days"] >= 200 and s["tickers"] >= 100)
        s["years_neg_2022_26"] = yrs; s["STOP"] = bool(stop)
        s["verdict"] = "STOP" if stop else ("FORWARD_CANDIDATE" if ok else ("WEAK" if (s["mean"] <= -0.3 and s["day_bound"] < 0) else "NULL"))
    res["tests"][name] = s
    log(name, json.dumps({k: s.get(k) for k in ("n", "mean", "median", "by_window", "block_bound", "day_bound", "days", "tickers", "years_neg_2022_26", "verdict")}))
DS = res["descriptive"]
DS["uncovered_conf0_vs_covered_conf1_3"] = summary(contrast(UNCOV0, COV13))
for nm, m in (("P3", P3), ("S1", S1), ("Q3", Q3), ("uncovered_conf0", UNCOV0), ("covered_conf1_3", COV13)):
    ix = np.flatnonzero(m & INW)
    DS[f"raw_{nm}"] = {"n": int(len(ix)), "A2w_mean": round(float(np.nanmean(A2w[ix])), 3), "A2w_median": round(float(np.nanmedian(A2w[ix])), 3),
                       "dv_median_musd": round(float(np.nanmedian(DV[ix]) / 1e6), 1), "atr_pct_median": round(float(np.nanmedian(ATRP[ix]) * 100), 2)}
log("descriptive", json.dumps({k: v for k, v in DS.items() if k.startswith("raw_")}))
log("coverage proxy", json.dumps({k: DS["uncovered_conf0_vs_covered_conf1_3"].get(k) for k in ("n", "mean", "median", "by_window", "day_bound")}))
json.dump(res, open(f"{H}/RESULT{'_FORWARD' if FWD else ''}.json", "w"), indent=1, default=str, ensure_ascii=False)
log("done")
