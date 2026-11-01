"""QUALITY_POOL_V1 — the sealed run (SPEC.md, 7761e22). One run."""
import os, sys, json, time
import numpy as np, pandas as pd
from scipy.stats import spearmanr
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import logging; logging.disable(logging.WARNING)
from book2 import Book21, block_bound, day_bound                                  # noqa: E402
import edge_replay as er                                                          # noqa: E402
from brain import registry                                                        # noqa: E402
ALPHA = 0.05 / 3
W = {"MINE": ("2010-01-04", "2015-12-31"), "VERIFY": ("2016-01-04", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-06-30")}
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
rng = np.random.default_rng(20261101)

b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; R2 = b.R2; tk = b.tk; c = b.c
idx = np.arange(n); E = b.ok & np.isfinite(R2)
dvol = c * b.B.avg_vol_20d.to_numpy(float); el = np.flatnonzero(E)
C = pd.DataFrame({"d": D[el], "v": dvol[el], "b": b.band[el], "q": b.aq(el), "r": R2[el]})
C["vq"] = C.groupby("d").v.rank(pct=True).mul(5).clip(upper=4.999).astype(int)
VQ = np.full(n, -1); VQ[el] = C.vq.to_numpy()
cm = C.groupby(["d", "vq", "b", "q"]).r.mean()
SX = np.full(n, np.nan); SX[el] = R2[el] - cm.reindex(pd.MultiIndex.from_arrays([C.d, C.vq, C.b, C.q])).to_numpy(); del C
U = E & np.isfinite(SX)
WIN = {w: b.in_window(idx, *r) for w, r in W.items()}
WN = np.where(WIN["MINE"], "MINE", np.where(WIN["VERIFY"], "VERIFY", np.where(WIN["HOLDOUT"], "HOLDOUT", "")))
log("frame + control")

# CIK per row (series → cik)
ET = pd.read_parquet(f"{RO}/earn_stage0_v1/data/earn_timing.parquet", columns=["series", "cik"]).dropna().drop_duplicates("series")
s2c = dict(zip(ET.series, ET.cik.astype(int)))
CIK = pd.Series(b.B["series"].to_numpy()).map(s2c).to_numpy()
FU = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/sec/fund_annual.parquet")
A = FU.Assets
FU["Q1"] = FU.GP / A; FU["Q2"] = FU.get("OperatingIncomeLoss") / A
FU["Q3"] = (FU.get("NetIncomeLoss") - FU.get("NetCashProvidedByUsedInOperatingActivities")) / A
FU["Q4"] = FU.LIAB / A; FU["Q5"] = A / FU.Assets_prev - 1
FU = FU[["cik", "filed", "Q1", "Q2", "Q3", "Q4", "Q5"]].copy(); FU["fd"] = pd.to_datetime(FU.filed)
SIGN = {"Q1": 1, "Q2": 1, "Q3": -1, "Q4": -1, "Q5": -1}

# monthly cross-section: first session of each month
cal = np.unique(D); mf = pd.Series(cal).groupby(pd.Series(cal).str[:7]).first().to_numpy()
rows = np.flatnonzero(U & np.isin(D, mf) & pd.notna(CIK) & (D >= "2010-01-04"))
X = pd.DataFrame({"i": rows, "d": pd.to_datetime(D[rows]), "cik": CIK[rows].astype(float).astype(int)}).sort_values("d")
X = pd.merge_asof(X, FU.drop(columns="filed").sort_values("fd"), left_on="d", right_on="fd", by="cik", direction="backward", allow_exact_matches=False)
X = X[(X.d - X.fd).dt.days <= 400].copy()
for q, s in SIGN.items():
    X[q] = X[q].replace([np.inf, -np.inf], np.nan)
    X["r" + q] = s * X.groupby("d")[q].rank(pct=True) + (0 if s > 0 else 1)
rq = ["r" + q for q in SIGN]
X["QUALITY"] = X[rq].mean(axis=1).where(X[rq].notna().sum(axis=1) >= 3)
X = X[X.QUALITY.notna()].copy()
X["SX"] = SX[X.i.to_numpy()]; X["win"] = WN[X.i.to_numpy()]; X["ds"] = X.d.dt.strftime("%Y-%m-%d"); X["y"] = X.ds.str[:4]
X["vq"] = VQ[X.i.to_numpy()]
log("monthly cross-section rows", len(X), "months", X.ds.nunique(), {w: int((X.win == w).sum()) for w in W})

def monthly_ic(df, col):
    def one(g):
        g = g[[col, "SX"]].dropna()                       # run 2: a factor missing for a stock is skipped (run 1 returned NaN)
        return spearmanr(g[col], g.SX).statistic if len(g) > 30 else np.nan
    return df.groupby("ds").apply(one).dropna()
ic = monthly_ic(X[X.win != ""], "QUALITY")
icm = ic[ic.index < "2016"]; yy = icm.groupby(icm.index.str[:4]).mean()
same = int((np.sign(yy) == np.sign(icm.mean())).sum())
res = {"spec": "SPEC.md (7761e22)", "rows": int(len(X)), "T0": {"IC_MINE": round(float(icm.mean()), 4), "years_same_sign": f"{same}/{len(yy)}",
       "yearly": yy.round(3).to_dict()}}
res["T0"]["STOP"] = bool(icm.mean() < 0.02 or same < 4)
pl = []
M = X[X.win == "MINE"]
for _ in range(200):
    sh = M.groupby("ds").QUALITY.transform(lambda s: s.sample(frac=1, random_state=int(rng.integers(1e9))).to_numpy())
    pl.append(float(M.assign(Q=sh.to_numpy()).groupby("ds").apply(lambda g: spearmanr(g.Q, g.SX).statistic).mean()))
res["T0"]["placebo_p95"] = round(float(np.percentile(pl, 95)), 4)
res["IC_by_window"] = {w: round(float(ic[[x in set(X[X.win == w].ds) for x in ic.index]].mean()), 4) for w in W}
res["IC_single"] = {q: {w: round(float(monthly_ic(X[X.win == w], "r" + q).mean()), 4) for w in W} for q in SIGN}
log("T0", res["T0"], "IC by window", res["IC_by_window"])

def verdict(series, judged=True):
    s = series.dropna(); mv = s[[d < "2022" for d in s.index]]
    m_, v_ = s[[d < "2016" for d in s.index]], s[[("2016" <= d < "2022") for d in s.index]]
    yy = mv.groupby(mv.index.str[:4]).mean(); ys = mv.groupby(mv.index.str[:4]).sum()
    share = float(ys.clip(lower=0).max() / max(ys.clip(lower=0).sum(), 1e-9))
    bb = block_bound(mv.to_numpy(), mv.index.to_numpy(), ALPHA); db = day_bound(mv.to_numpy(), mv.index.to_numpy(), ALPHA)
    r = {"MV": round(float(mv.mean()), 3), "MINE": round(float(m_.mean()), 3), "VERIFY": round(float(v_.mean()), 3),
         "HOLDOUT": round(float(s[[d >= "2022" for d in s.index]].mean()), 3) if (s.index >= "2022").any() else None,
         "block_bound": round(bb, 3), "day_bound": round(db, 3), "years_pos": f"{int((yy > 0).sum())}/{len(yy)}", "max_year_share": round(share, 3), "n": int(len(mv))}
    sup = r["MV"] >= 0.5 and bb > 0 and r["MINE"] > 0 and r["VERIFY"] > 0 and int((yy > 0).sum()) >= 9 and share <= 0.25
    v = "SUPPORTED" if sup else ("WEAK" if (r["MV"] >= 0.3 and db > 0) else "NULL")
    r["verdict"] = ("NOT JUDGED (T0 STOP) — " + v) if res["T0"]["STOP"] else v
    return r

# H2 standalone: monthly top quintile mean SX
X["qq"] = X.groupby("ds").QUALITY.rank(pct=True)
top = X[X.qq > 0.8].groupby("ds").SX.mean()
res["H2_STANDALONE"] = verdict(top)
res["H2_STANDALONE"]["by_adv_quintile"] = X[X.qq > 0.8].groupby("vq").SX.mean().round(3).to_dict()
res["H2_STANDALONE"]["bottom_quintile"] = round(float(X[X.qq <= 0.2].SX.mean()), 3)
# H3 composite vs the best single Q (chosen on MINE IC)
best = max(SIGN, key=lambda q: res["IC_single"][q]["MINE"] if np.isfinite(res["IC_single"][q]["MINE"]) else -9)
X["qb"] = X.groupby("ds")["r" + best].rank(pct=True)
res["H3_COMPOSITE_VS_BEST"] = {"best_single": best, **verdict(top - X[X.qb > 0.8].groupby("ds").SX.mean())}
# H1 pool filter: pool candidates get the QUALITY of their stock at that month's first session
lab = {col: nm for nm, col in er.SETUPS}; reg = set()
for e in registry.live_edges(direction="long"):
    if e.get("col") in lab and (e.get("stats") or {}).get("median") is not None: reg.add(lab[e["col"]])
FI = pd.concat([pd.read_parquet(f"{RO}/{v}/fires.parquet") for v in ("edge_hist_v1", "edge_hist_v2")]).drop_duplicates()
FI = FI[FI.setup.isin(reg)].drop_duplicates(["ticker", "d"])
FI["i"] = b.rows_of("sym", FI.ticker.to_numpy(), FI.d.to_numpy()); FI = FI[FI.i >= 0]
FI = FI[U[FI.i.to_numpy()] & (FI.d >= "2010-01-04")].copy()
FI["tk"] = tk[FI.i.to_numpy()]; FI["m"] = FI.d.str[:7]; FI["SX"] = SX[FI.i.to_numpy()]
X["tk"] = tk[X.i.to_numpy()]; X["m"] = X.ds.str[:7]
FI = FI.merge(X[["tk", "m", "qq"]], on=["tk", "m"], how="inner")
FI["terc"] = np.where(FI.qq > 2 / 3, "top", np.where(FI.qq <= 1 / 3, "bot", "mid"))
dd = FI[FI.terc != "mid"].groupby(["d", "terc"]).SX.mean().unstack().dropna()
res["H1_POOL_FILTER"] = {**verdict(dd["top"] - dd["bot"]), "pool_rows_with_quality": int(len(FI))}
# descriptive: sector-demeaned IC
try:
    sm = json.load(open("/Users/sachoki/Desktop/sachoki-desktop/data/sector_map.json")); sm = sm.get("map", sm)
    X["sector"] = pd.Series(b.B["sym"].to_numpy()[X.i.to_numpy()]).map(sm).fillna("?").to_numpy()
    X["Qs"] = X.QUALITY - X.groupby(["ds", "sector"]).QUALITY.transform("mean")
    res["IC_sector_demeaned"] = {w: round(float(monthly_ic(X[X.win == w], "Qs").mean()), 4) for w in W}
except Exception as e:
    res["IC_sector_demeaned"] = str(e)[:120]
for k in ("H1_POOL_FILTER", "H2_STANDALONE", "H3_COMPOSITE_VS_BEST"):
    log(k, {kk: vv for kk, vv in res[k].items() if kk not in ("by_adv_quintile",)})
log("IC single", res["IC_single"], "sector-demeaned", res["IC_sector_demeaned"])
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written")
