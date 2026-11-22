"""ZONE_L34_TZL step 2 — DESCRIPTIVE MINE 2004-12: does the zone add anything to the known L34→L34 Z→T1 continuity edge
(project_l34_continuity)? L34 on bar t (T1/T1G) and on t−1 (Z code). M − cell mean of ALL eligible bars, cell year × $vol-q × ATR-q × band."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
ST = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross"; LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"
LO, HI = "2004-01-02", "2012-12-31"; rng = np.random.default_rng(20261124)
bk = Book21(first=LO, last=HI, hist=LAKE); n = bk.n; D = bk.D; idx = np.arange(n); M = bk.market_excess(); c = bk.c; av = bk.B["avg_vol_20d"].to_numpy(float)
EL = bk.ok & np.isfinite(M) & bk.in_window(idx, LO, HI); starts = np.asarray(bk.starts); first = np.zeros(n, bool); first[starts] = True
S = pd.read_parquet(f"{ST}/daily.parquet", columns=["sym", "d", "lsig", "tz", "zone"], filters=[("d", "<=", HI)]); j = bk.rows_of("sym", S.sym.to_numpy(), S.d.to_numpy()); k = j >= 0
LS = np.full(n, None, object); TZ = np.full(n, None, object); ZN = np.full(n, -1); LS[j[k]] = S.lsig.astype(object).to_numpy()[k]; TZ[j[k]] = S.tz.astype(object).to_numpy()[k]; ZN[j[k]] = S.zone.to_numpy()[k]
L34 = LS == "L34"; pL = np.r_[False, L34[:-1]] & ~first; pZ = pd.Series(np.r_[None, TZ[:-1]]).fillna("").str.startswith("Z").to_numpy() & ~first
CONT = L34 & pL & pZ & pd.Series(TZ).fillna("").isin(["T1", "T1G"]).to_numpy()
yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
for yy in np.unique(yrs[EL]):
    g_ = np.flatnonzero(EL & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band); L500 = (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False).to_numpy() <= 500)
cell = ((pd.Series(yrs).astype(int).to_numpy() * 5 + dvq) * 5 + aq) * 3 + band
out = {}
for uni, U in (("liquid500", L500), ("all", np.ones(n, bool))):
    base = EL & U; cm = pd.Series(M[base]).groupby(cell[base]).mean(); rows = []
    for nm, m in (("cont | in zone", CONT & (ZN >= 0)), ("cont | out of zone", CONT & (ZN < 0)), ("cont | all", CONT),
                  ("cont | all | band 21-89", CONT & (band == 1)), ("cont | in zone | band 21-89", CONT & (ZN >= 0) & (band == 1)), ("cont | out | band 21-89", CONT & (ZN < 0) & (band == 1))):
        e = np.flatnonzero(base & m); x = M[e] - cm.reindex(cell[e]).to_numpy(); ok = np.isfinite(x); e, x = e[ok], x[ok]
        if len(x) < 30:
            rows.append({"group": nm, "n": len(x)}); continue
        ud, di = np.unique(D[e], return_inverse=True); s_ = np.bincount(di, x); w_ = np.bincount(di).astype(float); I = rng.integers(0, len(ud), (500, len(ud))); bs = s_[I].sum(1) / w_[I].sum(1)
        yr = pd.Series(x).groupby(yrs[e]).mean()
        rows.append({"group": nm, "n": len(x), "days": len(ud), "M_x": round(x.mean(), 3), "ci": f"[{np.percentile(bs, 2.5):.2f}, {np.percentile(bs, 97.5):.2f}]",
                     "median": round(float(np.median(x)), 2), "yrs+": f"{int((yr > 0).sum())}/{len(yr)}"})
    T = pd.DataFrame(rows); out[uni] = T.to_dict("records"); print(f"\n== {uni}"); print(T.to_string(index=False))
json.dump(out, open(f"{H}/CONT_OUTZONE_MINE.json", "w"), indent=1, default=str)
