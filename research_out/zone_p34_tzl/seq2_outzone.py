"""ZONE_P34_TZL step 2 — DESCRIPTIVE, MINE 2004-12: is P89→P34 (P34 bar, no P89 that bar, a P89 1-10 bars earlier) a zone effect or a
general 'reclaim EMA34 after an EMA89 cross' pattern? Book21 M (Book60 market-excess) − cell mean of ALL eligible bars, cell = year ×
$vol-q × ATR-q × band (no box position: out-of-zone bars have none). Day-cluster CI 500. Store: research_features/zone_pcross."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
ST = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross"; LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"
LO, HI = "2004-01-02", "2012-12-31"; rng = np.random.default_rng(20261124)
bk = Book21(first=LO, last=HI, hist=LAKE); n = bk.n; D = bk.D; idx = np.arange(n); M = bk.market_excess(); EL = bk.ok & np.isfinite(M) & bk.in_window(idx, LO, HI)
c = bk.c; av = bk.B["avg_vol_20d"].to_numpy(float); yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
for yy in np.unique(yrs[EL]):
    g_ = np.flatnonzero(EL & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band); L500 = (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False).to_numpy() <= 500)
S = pd.read_parquet(f"{ST}/daily.parquet", columns=["sym", "d", "p34", "p89", "p34_age", "p89_age", "zone", "tz"], filters=[("d", ">=", LO), ("d", "<=", HI)])
S["j"] = bk.rows_of("sym", S.sym.to_numpy(), S.d.to_numpy()); S = S[S.j >= 0]; S = S[EL[S.j.to_numpy()]].copy(); j = S.j.to_numpy()
S["M"] = M[j]; S["l500"] = L500[j]; S["tk"] = bk.tk[j]
S["cell"] = pd.Series(yrs[j]).str.cat([pd.Series(dvq[j]).astype(str), pd.Series(aq[j]).astype(str), pd.Series(band[j]).astype(str)], sep="_").to_numpy()
S["inz"] = S.zone >= 0
S["SEQ2"] = S.p34 & ~S.p89 & S.p89_age.between(1, 10); S["SEQ"] = S.p89 & ~S.p34 & S.p34_age.between(1, 10)
S["P34o"] = S.p34 & ~S.p89 & ~S.p89_age.between(1, 10)


def row(x, name):
    if len(x) < 100:
        return {"group": name, "n": len(x)}
    r = (x.M - x.cm).to_numpy(); ud, di = np.unique(x.d, return_inverse=True); s_ = np.bincount(di, r); w_ = np.bincount(di).astype(float)
    I = rng.integers(0, len(ud), (500, len(ud))); bs = s_[I].sum(1) / w_[I].sum(1); yr = pd.Series(r).groupby(x.d.str[:4].to_numpy()).mean(); o_ = np.argsort(-x.M.to_numpy())
    return {"group": name, "n": len(x), "days": len(ud), "tickers": x.tk.nunique(), "M_x": round(r.mean(), 3), "ci": f"[{np.percentile(bs, 2.5):.2f}, {np.percentile(bs, 97.5):.2f}]",
            "median": round(float(np.median(r)), 2), "drop3": round(float(r[o_[3:]].mean()), 3), "yrs+": f"{int((yr > 0).sum())}/{len(yr)}"}
out = {}
pd.set_option("display.width", 220)
for uni in ("liquid500", "all"):
    U = S[S.l500] if uni == "liquid500" else S
    U = U.assign(cm=U.M.groupby(U.cell).transform("mean"))
    rows = []
    for g in ("SEQ2", "SEQ", "P34o"):
        nm = {"SEQ2": "P89→P34 ≤10", "SEQ": "P34→P89 ≤10", "P34o": "P34, no P89 ≤10 before/same"}[g]
        rows += [row(U[U[g] & U.inz], f"{nm} | in zone"), row(U[U[g] & ~U.inz], f"{nm} | out of zone"), row(U[U[g]], f"{nm} | all")]
    for b, bn in ((0, "<21"), (1, "21-89"), (2, ">=89")):
        rows += [row(U[U.SEQ2 & U.inz & (band[U.j.to_numpy()] == b)], f"P89→P34 in zone | band {bn}"), row(U[U.SEQ2 & ~U.inz & (band[U.j.to_numpy()] == b)], f"P89→P34 out of zone | band {bn}")]
    for lag in ((1, 3), (4, 10)):
        rows.append(row(U[U.SEQ2 & U.inz & U.p89_age.between(*lag)], f"P89→P34 in zone | P89 {lag[0]}-{lag[1]} bars before"))
    T = pd.DataFrame(rows); out[uni] = T.to_dict("records"); print(f"\n===== {uni}  bars {len(U):,}"); print(T.to_string(index=False))
json.dump(out, open(f"{H}/SEQ2_OUTZONE_MINE.json", "w"), indent=1, default=str)
