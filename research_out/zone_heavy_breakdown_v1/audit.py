"""ZONE_HEAVY_BREAKDOWN_V1 — candidate audit of the SUPPORTED H1 (user ✅ 2026-11-22 'g gaakete'). Tries to KILL it on VERIFY 2013-21
(and shows MINE): top-20 tickers removed · 2020-21 removed · 1/99 trim of M · momentum/RS-free cells (+ ret60 quintile, + SPY-relative
ret60 sign) · threshold plateau (heavy ≥ 2 / 3 / 4×, light < 0.8 / 1.2) · day-mean (one vote per day) · per-day mass cap (≤ 3 events/day)
· lookahead review in the README. Same definitions / cells as test.py; one KILL = the check flips the sign or the bound."""
import json, os, sys
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21, block_bound  # noqa: E402
LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"; ST = "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross"
WIN = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31")}
bk = Book21(first="2004-01-02", last="2021-12-31", hist=LAKE); n = bk.n; D = bk.D; idx = np.arange(n); c = bk.c; tk = np.asarray(bk.tk)
av = bk.B["avg_vol_20d"].to_numpy(float); v = bk.B["volume"].to_numpy(float); starts = np.asarray(bk.starts); avp = np.r_[np.nan, av[:-1]]; avp[starts] = np.nan
M = bk.market_excess(); yrs = pd.Series(D).str[:4].to_numpy(); dv = c * av; dvq = np.full(n, -1)
for yy in np.unique(yrs[bk.ok]):
    g_ = np.flatnonzero(bk.ok & (yrs == yy)); qs = np.quantile(dv[g_], [.2, .4, .6, .8]); dvq[g_] = np.searchsorted(qs, dv[g_], side="right")
aq = np.asarray(bk.aq(idx)); band = np.asarray(bk.band); L500 = (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False).to_numpy() <= 500)
sid = np.repeat(np.arange(len(starts)), np.diff(np.r_[starts, n])); pos = idx - starts[sid]
c60 = np.r_[np.full(60, np.nan), c[:-60]]; c60[pos < 60] = np.nan; R60 = c / c60 - 1
okr = bk.ok & np.isfinite(R60); r60q = np.full(n, -1); r60q[okr] = np.minimum((pd.Series(R60[okr]).groupby(D[okr]).rank(pct=True).to_numpy() * 5).astype(int), 4)
mkt = pd.Series(R60[okr]).groupby(D[okr]).median(); rel = R60 - pd.Series(D).map(mkt).to_numpy(); relpos = (rel > 0).astype(int)
Z = pd.read_parquet(f"{ST}/zones.parquet", columns=["tk", "zlo", "zhi", "ztype", "zb_d", "zl"]); Z = Z[(Z.zl == -1) & Z.zb_d.notna()].copy(); Z["zb_d"] = Z.zb_d.astype(str)
b = bk.rows_of("ticker", Z.tk.to_numpy(), Z.zb_d.to_numpy()); Z = Z.assign(b=b)[b >= 0].copy(); b = Z.b.to_numpy()
Z = Z[L500[b]].copy(); b = Z.b.to_numpy()
Z["vrel"] = v[b] / avp[b]; Z["yr"] = yrs[b]; Z["d"] = D[b]; Z["tkr"] = tk[b]; Z["M"] = M[b]
bw = ((Z.zhi - Z.zlo) / c[b]).to_numpy(); Z["bw"] = pd.Series(bw).groupby(Z.yr.to_numpy()).transform(lambda s: pd.qcut(s.rank(method="first"), 3, labels=False)).to_numpy()
base_cell = Z.yr + "_" + pd.Series(dvq[b]).astype(str).to_numpy() + "_" + pd.Series(aq[b]).astype(str).to_numpy() + "_" + pd.Series(band[b]).astype(str).to_numpy() + "_" + Z.bw.astype(str) + "_" + Z.ztype.astype(str)
Z["cell"] = base_cell; Z["cell_mom"] = base_cell + "_m" + pd.Series(r60q[b]).astype(str).to_numpy() + "_r" + pd.Series(relpos[b]).astype(str).to_numpy()
rng = np.random.default_rng(20261124)


def run(U, w, heavy=2.5, light=1.0, cell="cell", trim=False, drop_top20=False, drop_years=(), cap=None, daymean=False):
    U = U[bk.in_window(U.b.to_numpy(), *WIN[w]) & bk.ok[U.b.to_numpy()]].copy(); U = U[np.isfinite(U.M)]
    if drop_years:
        U = U[~U.yr.isin(drop_years)]
    if trim:
        lo, hi = U.M.quantile([0.01, 0.99]); U["M"] = U.M.clip(lo, hi)
    U["x"] = U.M - U.groupby(cell).M.transform("mean")
    Hh, Ll = U[U.vrel >= heavy], U[U.vrel < light]
    if drop_top20:
        top = pd.concat([Hh, Ll]).tkr.value_counts().index[:20]; Hh, Ll = Hh[~Hh.tkr.isin(top)], Ll[~Ll.tkr.isin(top)]
    if cap:
        Hh = Hh.groupby("d").head(cap); Ll = Ll.groupby("d").head(cap)
    if daymean:
        hd = Hh.groupby("d").x.mean(); ld = Ll.groupby("d").x.mean(); diff = float(hd.mean() - ld.mean())
    else:
        diff = float(Hh.x.mean() - Ll.x.mean())
    N = len(Hh) + len(Ll); y = np.r_[Hh.x.to_numpy() * N / len(Hh), -Ll.x.to_numpy() * N / len(Ll)]; dd = np.r_[Hh.d.to_numpy(), Ll.d.to_numpy()]
    yd = (Hh.groupby("yr").x.mean() - Ll.groupby("yr").x.mean()).dropna()
    return {"diff": round(diff, 3), "median_diff": round(float(Hh.x.median() - Ll.x.median()), 3), "bb": round(block_bound(y, dd, 0.025, -1, nb=2000), 3),
            "n_h": int(len(Hh)), "n_l": int(len(Ll)), "yrs_neg": f"{int((yd < 0).sum())}/{len(yd)}"}
CHECKS = [("as sealed", {}), ("top-20 tickers removed", {"drop_top20": True}), ("2020-21 removed", {"drop_years": ("2020", "2021")}),
          ("1/99 trim", {"trim": True}), ("momentum + RS-relative cells", {"cell": "cell_mom"}), ("day-mean (1 vote/day)", {"daymean": True}),
          ("≤ 3 events per day", {"cap": 3}), ("heavy ≥ 2×", {"heavy": 2.0}), ("heavy ≥ 3×", {"heavy": 3.0}), ("heavy ≥ 4×", {"heavy": 4.0}),
          ("light < 0.8×", {"light": 0.8}), ("light < 1.2×", {"light": 1.2})]
out = {}
for w in WIN:
    rows = []
    for nm, kw in CHECKS:
        r = run(Z, w, **kw); r["check"] = nm; r["kill"] = bool(r["diff"] > -0.19 or (w == "VERIFY" and r["bb"] >= 0)); rows.append(r)
    T = pd.DataFrame(rows)[["check", "diff", "median_diff", "bb", "yrs_neg", "n_h", "n_l", "kill"]]; out[w] = T.to_dict("records")
    print(f"\n=== {w}"); print(T.to_string(index=False))
json.dump(out, open(f"{H}/AUDIT.json", "w"), indent=1)
