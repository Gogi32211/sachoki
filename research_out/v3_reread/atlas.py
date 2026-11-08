"""V3 RE-READ (A) — every lake atom (Superchart marks + Edge setups) under Protocol v3, descriptive (user 2026-11-08: "Zveli kvlevebi
v3-it gadaikitxe"). Old sealed verdicts are NOT changed; this shows what v3 would say.
Per atom × horizon (h10, h20, book60): RAW % (mean / median / % up), M = raw − same-day mean of all eligible bars (decides), A2 (matched
cell, descriptive), stationary block bootstrap (mean block 20 days) lower bound on the daily M series, era table (2004-07 / 08-12 / 13-17 /
18-21 / 22-26: works / flat / against from the day-series t), v3 verdict (+0.19 / block bound > 0 / ≥ 200 days / ≥ 100 tickers;
WEAK +0.095 and day t > 1.96), and a BH q over ALL atom × horizon tests (many tests → many lucky passes; q tells how many)."""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.abspath(os.path.join(H, "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd
from numba import njit
from analytics.engine import Store
from analytics import paths

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
st = Store.get(); N = st.N; days = np.asarray(st.days); ND = len(days); day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid)
ERAS = (("2004-07", "2004-01-01", "2007-12-31"), ("2008-12", "2008-01-01", "2012-12-31"), ("2013-17", "2013-01-01", "2017-12-31"),
        ("2018-21", "2018-01-01", "2021-12-31"), ("2022-26", "2022-01-01", "2099-12-31"))
era_of_day = np.full(ND, -1, np.int8)
for k, (_, lo, hi) in enumerate(ERAS):
    era_of_day[(days >= lo) & (days <= hi)] = k
O = pd.read_parquet(paths.OUTCOMES, columns=["R_h10", "R_h20", "R_book60", "matured_h10", "matured_h20", "matured_book60"])
HZ = {"h10": "R_h10", "h20": "R_h20", "book60": "R_book60"}
elig = np.asarray(st.elig); TODAY = "2026-11-07"
R, M, A2, OK = {}, {}, {}, {}
for h, col in HZ.items():
    r = O[col].to_numpy(float); ok = elig & np.isfinite(r) & O[f"matured_{h}"].notna().to_numpy() & (O[f"matured_{h}"].fillna("9999").astype(str).to_numpy() <= TODAY)
    cnt = np.bincount(day[ok], minlength=ND).astype(float); sm = np.bincount(day[ok], r[ok], minlength=ND)
    dm = np.divide(sm, cnt, out=np.full(ND, np.nan), where=cnt > 0)
    R[h], M[h], OK[h] = r, r - dm[day], ok
    A2[h] = np.asarray(st.Akind[h], np.float64)
del O
log("outcomes ready")


@njit(cache=True)
def block_lb(x, reps, mb, seed, q):
    np.random.seed(seed); n = len(x); out = np.empty(reps)
    for k in range(reps):
        s = 0.0; i = 0
        while i < n:
            st_ = np.random.randint(n); L = np.random.geometric(1.0 / mb); m = min(L, n - i)
            for j in range(m):
                s += x[(st_ + j) % n]
            i += m
        out[k] = s / n
    out.sort(); return out[int(q * reps)]


names = st.meta["names"]; kinds = st.meta["kind"]; fams = st.meta["family"]
rows = []
for ai, (nm, kd, fm) in enumerate(zip(names, kinds, fams)):
    rr_all = np.asarray(st.atom_rows(nm))
    if len(rr_all) < 300:
        continue
    for h in HZ:
        rr = rr_all[OK[h][rr_all]]
        if len(rr) < 300:
            continue
        d = day[rr]; ud, inv = np.unique(d, return_inverse=True)
        if len(ud) < 200 and len(ud) < 100:
            continue
        cnt = np.bincount(inv).astype(float); ms = np.bincount(inv, M[h][rr]) / cnt          # daily mean of M (each day once)
        mean = float(M[h][rr].mean()); dmean = float(ms.mean()); se = ms.std(ddof=1) / np.sqrt(len(ms)) if len(ms) > 1 else np.nan
        lb = float(block_lb(ms.astype(np.float64), 400, 20, 20261124, 0.025)) if len(ms) >= 30 else np.nan
        eras = {}
        for k, (en, _, _) in enumerate(ERAS):
            sel = era_of_day[ud] == k
            if sel.sum() >= 30:
                x = ms[sel]; t = x.mean() / (x.std(ddof=1) / np.sqrt(len(x)))
                eras[en] = round(float(x.mean()), 2) if abs(t) > 1.96 else 0.0
        works = [e for e, v in eras.items() if v > 0]; against = [e for e, v in eras.items() if v < 0]
        ntk = len(np.unique(tid[rr]))
        v = "SUPPORTED" if (dmean >= 0.19 and lb > 0 and len(ud) >= 200 and ntk >= 100) else ("WEAK" if dmean >= 0.095 and dmean / se > 1.96 else "NULL")
        rows.append({"atom": nm, "kind": kd, "family": fm, "h": h, "n": int(len(rr)), "days": int(len(ud)), "tickers": int(ntk),
                     "first": str(days[ud[0]]), "raw_mean": round(float(R[h][rr].mean()), 3), "raw_median": round(float(np.median(R[h][rr])), 3),
                     "up": round(float((R[h][rr] > 0).mean() * 100), 1), "M_day": round(dmean, 3), "M_mean": round(mean, 3),
                     "M_median": round(float(np.median(M[h][rr])), 3), "A2": round(float(np.nanmean(A2[h][rr])), 3), "lb": round(lb, 3), "t": round(float(dmean / se), 2),
                     "eras": eras, "works_in": works, "against_in": against, "v3": v})
    if ai % 200 == 0:
        log(ai, "/", len(names), "atoms ·", len(rows), "rows")
D = pd.DataFrame(rows)
from scipy.stats import norm
p = 1 - norm.cdf(D.t.fillna(0)); o = np.argsort(p); m = len(p); q = np.empty(m); q[o] = np.minimum.accumulate((p[o] * m / np.arange(1, m + 1))[::-1])[::-1]
D["q"] = np.minimum(q, 1).round(4)
D.to_parquet(f"{H}/atlas.parquet", index=False)
log("done", len(D), D.groupby(["h", "v3"]).size().to_dict())
