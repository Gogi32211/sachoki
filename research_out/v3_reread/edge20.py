"""EDGE 20-year table under Protocol v3 (user 2026-11-08: "v3-is mere EDGE 20 wlis cxrili gaakete"). DESCRIPTIVE — seen data, no
seal; it ranks the board, it does not certify anything (a v3 pass here is a forward candidate, not a finding).

One series per Edge setup: the historical replay fires 'EDGE:<setup>' (edge_replay on 2004 → 2021-09) joined with its production
code 'EDGEP:<code>' from 2021-10 (analytics.n44_why._prod_code; setups without a prod code end in 2021-09 and are marked so).
Per setup × horizon (h10 / h20 / book60 = the Book exit capped at 60 bars):
  RAW % (mean, median, % up) — shown, not deciding;
  M = raw − same-day mean of all eligible bars, averaged per DAY (each day once) — decides;
  stationary block-bootstrap lower bound (mean block 20 days, 2.5 %), day t;
  v3 verdict: SUPPORTED = M ≥ +0.19 & block bound > 0 & ≥ 200 days & ≥ 100 tickers; WEAK = M ≥ +0.095 & t > 1.96; else NULL;
  eras 2004-07 / 08-12 / 13-17 / 18-21 / 22-26: the era's day-mean M with its t (all values, not only significant ones);
  2004-21 only (before almost every setup was designed — the out-of-design-sample read), years with M > 0, max year share of |M|;
  price bands (< $21 / $21-89 / ≥ $89) M for the chosen horizon; BH q over all setup × horizon tests.
Output: edge20.parquet + EDGE20.md."""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.abspath(os.path.join(H, "..", ".."))
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd
from numba import njit
from analytics.engine import Store
from analytics import paths
from analytics.n44_why import _prod_code

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
st = Store.get(); days = np.asarray(st.days); ND = len(days); day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid)
ERAS = (("2004-07", "2004-01-01", "2007-12-31"), ("2008-12", "2008-01-01", "2012-12-31"), ("2013-17", "2013-01-01", "2017-12-31"),
        ("2018-21", "2018-01-01", "2021-12-31"), ("2022-26", "2022-01-01", "2099-12-31"))
era_of_day = np.full(ND, -1, np.int8)
for k, (_, lo, hi) in enumerate(ERAS):
    era_of_day[(days >= lo) & (days <= hi)] = k
year_of_day = np.array([int(d[:4]) for d in days])
CUT = int(np.searchsorted(days, "2021-10-01")); END_HIST = int(np.searchsorted(days, "2022-01-01"))
O = pd.read_parquet(paths.OUTCOMES, columns=["R_h10", "R_h20", "R_book60", "matured_h10", "matured_h20", "matured_book60"])
HZ = {"h10": "R_h10", "h20": "R_h20", "book60": "R_book60"}
elig = np.asarray(st.elig); TODAY = time.strftime("%Y-%m-%d")
band = np.asarray(st.dense_arr("C:band"))                       # 0 < $21 · 1 $21-89 · 2 ≥ $89 (lake price band at t)
R, M, OK = {}, {}, {}
for h, col in HZ.items():
    r = O[col].to_numpy(float)
    mat = O[f"matured_{h}"]
    ok = elig & np.isfinite(r) & mat.notna().to_numpy() & (mat.fillna("9999").astype(str).to_numpy() <= TODAY)
    cnt = np.bincount(day[ok], minlength=ND).astype(float); sm = np.bincount(day[ok], r[ok], minlength=ND)
    dm = np.divide(sm, cnt, out=np.full(ND, np.nan), where=cnt > 0)
    R[h], M[h], OK[h] = r, r - dm[day], ok
del O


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


def daymean(rr, h):
    d = day[rr]; ud, inv = np.unique(d, return_inverse=True)
    cnt = np.bincount(inv).astype(float); return ud, np.bincount(inv, M[h][rr]) / cnt


def tstat(x):
    return float(x.mean() / (x.std(ddof=1) / np.sqrt(len(x)))) if len(x) > 2 and x.std(ddof=1) > 0 else np.nan


names = [n for n in st.meta["names"] if n.startswith("EDGE:")]
rows = []
for nm in names:
    hist = np.asarray(st.atom_rows(nm)); hist = hist[day[hist] < CUT]
    prod = _prod_code(nm); pr = np.asarray(st.atom_rows(prod)) if prod and prod in st.idx else np.zeros(0, np.int64)
    pr = pr[day[pr] >= CUT]
    allr = np.union1d(hist, pr)
    for h in HZ:
        rr = allr[OK[h][allr]]
        if len(rr) < 100:
            continue
        ud, ms = daymean(rr, h); ntk = len(np.unique(tid[rr]))
        dmean = float(ms.mean()); t = tstat(ms)
        lb = float(block_lb(ms.astype(np.float64), 400, 20, 20261124, 0.025)) if len(ms) >= 30 else np.nan
        v = "SUPPORTED" if (dmean >= 0.19 and lb > 0 and len(ud) >= 200 and ntk >= 100) else ("WEAK" if dmean >= 0.095 and t > 1.96 else "NULL")
        er = {}
        for k, (en, _, _) in enumerate(ERAS):
            x = ms[era_of_day[ud] == k]
            er[en] = (round(float(x.mean()), 2), round(tstat(x), 1) if len(x) > 2 else None, int(len(x))) if len(x) >= 20 else None
        pre = ud < END_HIST; m21 = float(ms[pre].mean()) if pre.sum() >= 30 else np.nan; t21 = tstat(ms[pre]) if pre.sum() >= 30 else np.nan
        yr = pd.Series(ms).groupby(year_of_day[ud]).mean()
        share = float(yr.abs().max() / yr.abs().sum()) if yr.abs().sum() > 0 else np.nan
        bands = {}
        for b, bn in enumerate(("<21", "21-89", "≥89")):
            sel = band[rr] == b
            if sel.sum() >= 100:
                u2, m2 = daymean(rr[sel], h); bands[bn] = round(float(m2.mean()), 2)
        rows.append({"setup": nm[5:], "prod": prod[6:] if prod else "", "h": h, "n": int(len(rr)), "days": int(len(ud)), "tickers": ntk,
                     "first": str(days[ud[0]]), "last": str(days[ud[-1]]),
                     "raw_mean": round(float(R[h][rr].mean()), 2), "raw_median": round(float(np.median(R[h][rr])), 2),
                     "up": round(float((R[h][rr] > 0).mean() * 100), 1), "M": round(dmean, 3), "M_median": round(float(np.median(M[h][rr])), 2),
                     "lb": round(lb, 3), "t": round(t, 2), "v3": v, "M_04_21": round(m21, 3), "t_04_21": round(t21, 2) if np.isfinite(t21) else None,
                     "years_pos": f"{int((yr > 0).sum())}/{len(yr)}", "max_year_share": round(share, 2), "eras": er, "bands": bands})
    log(nm, "hist", len(hist), "prod", len(pr), prod or "—")
D = pd.DataFrame(rows)
from scipy.stats import norm
p = 1 - norm.cdf(D.t.fillna(0)); o = np.argsort(p); m = len(p); q = np.empty(m); q[o] = np.minimum.accumulate((p[o] * m / np.arange(1, m + 1))[::-1])[::-1]
D["q"] = np.minimum(q, 1).round(4)
D.to_parquet(f"{H}/edge20.parquet", index=False)


def era_txt(e):
    out = []
    for en, v in e.items():
        if v is None:
            out.append("·")
        else:
            out.append(f"{v[0]:+.2f}{'*' if v[1] is not None and abs(v[1]) > 1.96 else ''}")
    return " / ".join(out)


with open(f"{H}/EDGE20.md", "w") as f:
    f.write("# EDGE — 20 years under Protocol v3 (descriptive; seen data)\n\n"
            "M = return minus the same-day average of all stocks, per day (pp). SUPPORTED = M ≥ +0.19, block bound > 0, ≥ 200 days, ≥ 100 tickers. "
            "Eras 2004-07 / 08-12 / 13-17 / 18-21 / 22-26, * = |t| > 1.96, · = < 20 days. **2004-21** = before the setups were designed "
            "(most were found on 2021-26) — the honest read. Prod = production code joined from 2021-10 (empty = series ends 2021-09).\n\n")
    for h in ("book60", "h20", "h10"):
        X = D[D.h == h].sort_values("M", ascending=False)
        f.write(f"## {h} ({len(X)} setups · SUPPORTED {int((X.v3 == 'SUPPORTED').sum())} · WEAK {int((X.v3 == 'WEAK').sum())} · "
                f"2004-21 M ≥ +0.19 with t > 2: {int(((X.M_04_21 >= 0.19) & (X.t_04_21 > 2)).sum())})\n\n")
        f.write("| setup | prod | days | tickers | raw mean / med | M | bound | v3 | M 2004-21 (t) | eras | years + | bands <21 / 21-89 / ≥89 | q |\n"
                "|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
        for r in X.itertuples():
            b = r.bands or {}
            f.write(f"| {r.setup} | {r.prod or '—'} | {r.days} | {r.tickers} | {r.raw_mean:+.2f} / {r.raw_median:+.2f} | **{r.M:+.2f}** | {r.lb:+.2f} | {r.v3} | "
                    f"{r.M_04_21:+.2f} ({r.t_04_21}) | {era_txt(r.eras)} | {r.years_pos} | {b.get('<21', '·')} / {b.get('21-89', '·')} / {b.get('≥89', '·')} | {r.q} |\n")
        f.write("\n")
log("done", len(D), D.groupby(["h", "v3"]).size().to_dict())
