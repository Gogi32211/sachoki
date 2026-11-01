"""RANK_POOL_V1 — the sealed run (SPEC.md, f8a116a). One run."""
import os, sys, json, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import logging; logging.disable(logging.WARNING)
from book2 import Book21, block_bound, day_bound                                  # noqa: E402
import edge_replay as er                                                          # noqa: E402
from brain import registry                                                        # noqa: E402
APP = "/Users/sachoki/Desktop/sachoki-desktop/data"; HDATA = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/hist_data"
ALPHA = 0.05 / 6; KS = (2, 5, 10)
W = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-09-30")}
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
rng = np.random.default_rng(20261101)

b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; A2 = b.A2; tk = b.tk; c = b.c
idx = np.arange(n)
# ---- pool: registry long setups (mapped as PHASE2_HIST_V1), spine pick = highest registry median, core breaks ties
lab = {col: nm for nm, col in er.SETUPS}
reg = {}
for e in registry.live_edges(direction="long"):
    col = e.get("col"); med = (e.get("stats") or {}).get("median")
    if col in lab and med is not None and lab[col] not in reg:
        reg[lab[col]] = (float(med), e.get("tier") == "core", e["id"])
FI = pd.concat([pd.read_parquet(f"{RO}/{v}/fires.parquet") for v in ("edge_hist_v1", "edge_hist_v2")]).drop_duplicates()
FI = FI[FI.setup.isin(reg)].copy()
FI["med"] = FI.setup.map(lambda s: reg[s][0]); FI["core"] = FI.setup.map(lambda s: reg[s][1])
FI = FI.sort_values(["ticker", "d", "med", "core"], ascending=[True, True, False, False])
nset = FI.groupby(["ticker", "d"]).size()
FI = FI.drop_duplicates(["ticker", "d"]).reset_index(drop=True)
FI["nset"] = nset.reindex(pd.MultiIndex.from_arrays([FI.ticker, FI.d])).to_numpy()
fi = b.rows_of("sym", FI.ticker.to_numpy(), FI.d.to_numpy()); FI["i"] = fi
FI = FI[(fi >= 0)].copy(); i = FI.i.to_numpy()
FI = FI[b.ok[i] & np.isfinite(A2[i])].copy(); i = FI.i.to_numpy()
FI["A2"] = A2[i]; FI["band"] = b.band[i]
log("registry setups mapped", len(reg), "candidates", len(FI), "setups used", FI.setup.nunique())

# ---- features
EV = pd.read_parquet(f"{HDATA}/evidence.parquet", columns=["ticker", "date", "ev_n"]); EV["d"] = EV.date.astype(str).str[:10]
EV = EV.drop_duplicates(["ticker", "d"])
FI["EV"] = pd.Series(EV.ev_n.to_numpy(float), index=pd.MultiIndex.from_arrays([EV.ticker, EV.d])).reindex(
    pd.MultiIndex.from_arrays([FI.ticker, FI.d])).to_numpy(); del EV
con = duckdb.connect(); con.execute(f"ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
S = con.execute("""SELECT CAST(date AS VARCHAR)[:10] d, close FROM h.bars WHERE ticker='SPY'
                   QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe)=1 ORDER BY d""").fetchdf(); con.close()
spy = S.set_index("d").close
G = pd.Series(tk); ratio = c / pd.Series(D).map(spy).to_numpy(float)
ema = pd.Series(ratio).groupby(G).transform(lambda s: s.ewm(span=200, adjust=False, min_periods=120).mean()).to_numpy()
FI["RS"] = (ratio / ema - 1)[i]; FI["PRICE"] = np.log(c[i])
GH = pd.read_parquet(f"{RO}/phase2_hist_v1/gates_hist.parquet")
neg = ["G1_sub200", "G2_no_vol_event", "G3_vol_extreme", "G5_pinned", "G9_not_conso", "G10_rs_broken", "G11_t1_nb"]
GH["negc"] = GH[neg].sum(1); GH = GH.groupby(["ticker", "d"]).negc.max()
FI["CLEAN"] = -GH.reindex(pd.MultiIndex.from_arrays([FI.ticker, FI.d])).to_numpy(float); del GH
FI["CURRENT"] = FI.core.astype(float) * 1000 + FI.med * 10 + FI.EV.fillna(0) / 10
log("features", {f: round(float(FI[f].notna().mean()), 3) for f in ("EV", "RS", "PRICE", "CLEAN")})

# ---- windows (purged) + pools
FI["win"] = np.where(b.in_window(FI.i.to_numpy(), *W["MINE"]), "MINE", np.where(b.in_window(FI.i.to_numpy(), *W["VERIFY"]), "VERIFY", ""))
FI = FI[FI.win != ""].copy()
FI["psize"] = FI.groupby("d").A2.transform("size"); FI = FI[FI.psize >= 10].copy()
FI["pmean"] = FI.groupby("d").A2.transform("mean"); FI["y"] = FI.d.str[:4]
FI["jit"] = rng.random(len(FI)) * 1e-6
log("pool days", FI.d.nunique(), "rows", len(FI), {w: int(FI[FI.win == w].d.nunique()) for w in W})
res = {"spec": "SPEC.md (f8a116a)", "protocol": b.protocol, "pool": {"days": int(FI.d.nunique()), "rows": int(len(FI)),
       "median_pool": float(FI.groupby("d").size().median()), "setups": int(FI.setup.nunique())}}

# ---- T0: daily Spearman IC inside pools (MINE)
def daily_ic(df, f):
    x = df[[f, "A2", "d"]].dropna()
    x = x[x.groupby("d")[f].transform("size") >= 10]
    rf = x.groupby("d")[f].rank(); ra = x.groupby("d").A2.rank()
    tmp = pd.DataFrame({"d": x.d, "rf": rf, "ra": ra})
    ic = tmp.groupby("d").apply(lambda g: g.rf.corr(g.ra) if g.rf.nunique() > 1 else np.nan).dropna()
    return ic
T0, usable, sign = {}, [], {}
M = FI[FI.win == "MINE"]
for f in ("CURRENT", "EV", "RS", "PRICE", "CLEAN"):
    ic = daily_ic(M, f); yr = ic.groupby(ic.index.str[:4]).mean()
    s_ = np.sign(ic.mean()); same = int((np.sign(yr) == s_).sum())
    ok = abs(ic.mean()) >= 0.03 and same >= 7
    T0[f] = {"mean_IC": round(float(ic.mean()), 4), "days": int(len(ic)), "years_same_sign": f"{same}/{len(yr)}",
             "yearly": yr.round(3).to_dict(), "usable": bool(ok) if f != "CURRENT" else None}
    if f != "CURRENT" and ok: usable.append(f); sign[f] = float(s_)
    log("T0", f, T0[f]["mean_IC"], T0[f]["years_same_sign"], "usable" if ok else "")
res["T0"] = T0; res["T0"]["STOP"] = not usable; res["T0"]["usable"] = usable

# COMBO: mean of signed daily z-scores of the usable features (signs fixed on MINE)
if usable:
    z = []
    for f in usable:
        g = FI.groupby("d")[f]; zf = (FI[f] - g.transform("mean")) / g.transform("std").replace(0, np.nan)
        z.append(sign[f] * zf.fillna(0))
    FI["COMBO"] = np.mean(z, axis=0)
else:
    FI["COMBO"] = np.nan

# ---- top-K excess per day
def topk(f, K):
    x = FI[FI[f].notna()] if f != "CURRENT" else FI
    s = x[f].fillna(-1e9) + x.jit
    r = s.groupby(x.d).rank(ascending=False, method="first")
    sel = x[r <= K]
    e = sel.groupby("d").A2.mean() - sel.groupby("d").pmean.first()
    return e, sel
def verdict(e):
    d = e.index.to_numpy(); x = e.to_numpy()
    yy = pd.Series(x).groupby(pd.Series(d).str[:4].to_numpy()).mean()
    ys = pd.Series(x).groupby(pd.Series(d).str[:4].to_numpy()).sum()
    share = float(ys.clip(lower=0).max() / max(ys.clip(lower=0).sum(), 1e-9))
    win = FI.drop_duplicates("d").set_index("d").win.reindex(d).to_numpy()
    return {"mean": round(float(x.mean()), 3), "MINE": round(float(x[win == "MINE"].mean()), 3), "VERIFY": round(float(x[win == "VERIFY"].mean()), 3),
            "block_bound": round(block_bound(x, d, ALPHA), 3), "day_bound": round(day_bound(x, d, ALPHA), 3),
            "years": f"{int((yy > 0).sum())}/{len(yy)}", "max_year_share": round(share, 3), "days": int(len(x)), "yearly": yy.round(2).to_dict()}
# placebo: random K per day, analytic sampling (mean of K without replacement from the day's pool)
pv = FI.groupby("d").A2.agg(["var", "size"])
def placebo_p95(K, draws=500):
    v = (pv["var"] / K * (pv["size"] - K) / (pv["size"] - 1)).clip(lower=0).to_numpy()
    sims = rng.normal(0, np.sqrt(v), size=(draws, len(v))).mean(1)
    return round(float(np.percentile(sims, 95)), 3)

res["tests"] = {}; cur5 = None
for f, nm in (("CURRENT", "a_CURRENT"), ("EV", "b_EV"), ("RS", "c_RS"), ("PRICE", "d_PRICE"), ("CLEAN", "e_CLEAN"), ("COMBO", "f_COMBO")):
    if FI[f].notna().sum() == 0:
        res["tests"][nm] = {"verdict": "NOT RUN (no usable features)"}; continue
    out = {}
    for K in KS:
        e, sel = topk(f, K); out[f"K{K}"] = verdict(e); out[f"K{K}"]["placebo_p95"] = placebo_p95(K)
        if K == 5:
            e5, sel5 = e, sel
    v5 = out["K5"]
    out["bands_K5"] = {bl: round(float((sel5.A2 - sel5.pmean)[sel5.band == bd].mean()), 3) for bd, bl in ((0, "$5-21"), (1, "$21-89"), (2, ">=$89"))}
    sup = (v5["mean"] >= 0.5 and v5["block_bound"] > 0 and v5["MINE"] > 0 and v5["VERIFY"] > 0 and int(v5["years"].split("/")[0]) >= 12
           and v5["max_year_share"] <= 0.25 and np.sign(out["K2"]["mean"]) == np.sign(out["K10"]["mean"]) == 1 and v5["mean"] > v5["placebo_p95"])
    out["verdict"] = "SUPPORTED" if sup else ("WEAK" if (v5["mean"] >= 0.3 and v5["day_bound"] > 0) else "NULL")
    if f == "CURRENT":
        cur5 = e5
    else:
        dd = (e5 - cur5).dropna()
        out["vs_CURRENT_K5"] = {"diff": round(float(dd.mean()), 3), "block_bound": round(block_bound(dd.to_numpy(), dd.index.to_numpy(), ALPHA), 3), "days": int(len(dd))}
        out["better_than_current"] = bool(out["vs_CURRENT_K5"]["diff"] >= 0.3 and out["vs_CURRENT_K5"]["block_bound"] > 0)
    if res["T0"]["STOP"] and f != "CURRENT":
        out["verdict"] = "NOT JUDGED (T0 STOP) — " + out["verdict"]
    res["tests"][nm] = out
    log(nm, out["verdict"], "K2/K5/K10", out["K2"]["mean"], v5["mean"], out["K10"]["mean"], "M/V", v5["MINE"], v5["VERIFY"],
        "bb", v5["block_bound"], "yrs", v5["years"], "p95", v5["placebo_p95"], out.get("vs_CURRENT_K5", ""))
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written RESULT.json")
