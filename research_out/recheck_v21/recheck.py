"""RECHECK_V21 (user 2026-10-30 "gadatvale"): key results re-computed with Book21 (Protocol v2.1: stitched renames + ended-series
signals). Same event definitions as the original studies; old values are taken from their RESULT files. No new claims."""
import os, sys, json, glob, time
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from book2 import Book21, verdict_v2                                             # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
b = Book21(first="2004-01-02", last="2026-10-28"); n = b.n; D = b.D; A2 = b.A2; ok = b.ok & np.isfinite(A2)
log("Book21 eligible", int(ok.sum()))
W20 = {"MINE": ("2004-01-02", "2012-12-31"), "VERIFY": ("2013-01-02", "2021-12-31"), "HOLDOUT": ("2022-01-03", "2026-10-28")}
res = {}


def windows(ix, W):
    ix = ix[ix >= 0]; ix = ix[ok[ix]]; return {w: ix[b.in_window(ix, *r)] for w, r in W.items()}


def summ(parts, alpha):
    out = {w: {"n": int(len(v)), "A2": round(float(A2[v].mean()), 3) if len(v) else None} for w, v in parts.items()}
    mv = np.concatenate([parts[k] for k in list(parts)[:2]])
    r = verdict_v2(A2[mv], D[mv], b.tk[mv], alpha, mine_sign=np.sign(A2[parts[list(parts)[0]]].mean()))
    out["MV_verdict"] = {k: r[k] for k in ("n", "mean", "block_bound", "years_sign", "verdict")}; return out


# 1-2: edge book (2004-21)
EF = pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet")
core = EF.setup.str.contains("🏆RS|🕐DR|Coil-Floor")
W2 = {k: v for k, v in W20.items() if k != "HOLDOUT"}
res["edge_core"] = summ(windows(np.unique(b.rows_of("series", EF.ticker[core].to_numpy(), EF.d[core].to_numpy())), W2), 0.05)
res["edge_all"] = {w: {"n": int(len(v)), "A2": round(float(A2[v].mean()), 3)} for w, v in windows(np.unique(b.rows_of("series", EF.ticker.to_numpy(), EF.d.to_numpy())), W2).items()}
log("edge core", res["edge_core"]); log("edge all", res["edge_all"])
# 3: E1 (EARN_E123 windows)
E1 = pd.read_parquet(f"{RO}/earn_e123_v1/data/events_audit.parquet"); E1 = E1[E1.test == "E1"]
WE = {"MINE": ("2013-01-02", "2018-12-31"), "VERIFY": ("2019-01-02", "2023-12-29"), "HOLDOUT": ("2024-01-02", "2026-10-28")}
res["E1"] = summ(windows(b.rows_of("series", E1.ticker.to_numpy(), E1.d.to_numpy()), WE), 0.01)
log("E1", res["E1"])
# 4: CONF20 bottom decile (scores from the cached features, keyed by the OLD unstitched frame rows)
old = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026.parquet", columns=["ticker", "d"]).sort_values(["ticker", "d"]).reset_index(drop=True)
MD = json.load(open(f"{RO}/conf20_v1/conf20_model.json"))["model"]
import conf_score as cs                                                          # noqa: E402
FEATS = sorted(set(cs.cells().a) | set(cs.cells().b)); col = {f: f"f{FEATS.index(f)}" for f in MD["features"]}
SC = np.full(n, np.nan)
for f in sorted(glob.glob(f"{RO}/conf20_v1/data/feat_*.parquet")):
    x = pd.read_parquet(f, columns=["fi"] + list(col.values())); fi = x.fi.to_numpy()
    newi = b.rows_of("series", old.ticker.to_numpy()[fi], old.d.to_numpy()[fi]); k = newi >= 0
    SC[newi[k]] = sum(bb * x[col[ft]].to_numpy()[k] for ft, bb in zip(MD["features"], MD["betas"]))
del old
WC = {"TRAIN": W20["MINE"], "TEST": W20["VERIFY"], "HOLDOUT": W20["HOLDOUT"]}
idx = np.arange(n); cf = {}
for w, r in WC.items():
    m = ok & np.isfinite(SC) & b.in_window(idx, *r)
    cf[w] = {"n_bottom": int((m & (SC <= MD["p10_p90_train"][0])).sum()),
             "bottom_minus_all": round(float(A2[m & (SC <= MD["p10_p90_train"][0])].mean() - A2[m].mean()), 3),
             "top_minus_all": round(float(A2[m & (SC >= MD["p10_p90_train"][1])].mean() - A2[m].mean()), 3)}
res["CONF20"] = cf; log("CONF20", cf)
# 5: T11 @ RSI 60-80 (codes joined on (sym, d) with the shape check)
con = duckdb.connect(); con.execute("SET memory_limit='6GB'")
con.execute("ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
SEL = "ticker, CAST(date AS VARCHAR)[:10] d, coalesce(nullif(t_sig,''), nullif(z_sig,'')) code, open o, high hi, low lo, close cl"
X = con.execute(f"""SELECT * FROM (SELECT {SEL} FROM h.bars WHERE universe<>'index' AND date>='2004-01-01' AND date<='2021-12-31'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1
                    UNION ALL SELECT {SEL} FROM p.bars WHERE universe<>'index' AND date>='2022-01-01'
                    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker)=1) WHERE code IN ('T11','T10')""").fetchdf()
fi = b.rows_of("sym", X.ticker.to_numpy(), X.d.to_numpy()); k = fi >= 0; j = np.maximum(fi, 0)
shp = k & (np.abs(X.cl.to_numpy() / X.o.to_numpy() - b.c[j] / b.o[j]) < 1e-3) & (np.abs(X.hi.to_numpy() / X.lo.to_numpy() - b.h[j] / b.l[j]) < 1e-3)
CODE = np.full(n, "", dtype=object); CODE[fi[shp]] = X.code.to_numpy()[shp]; del X
Z = (b.rsi >= 60) & (b.rsi < 80); U = ok & np.isfinite(b.rsi)
t11 = {}
for w, r in W20.items():
    m = U & b.in_window(idx, *r)
    t11[w] = {"T11_A2": round(float(A2[m & Z & (CODE == "T11")].mean()), 3), "zone_A2": round(float(A2[m & Z].mean()), 3),
              "T10_A2": round(float(A2[m & Z & (CODE == "T10")].mean()), 3), "n_T11": int((m & Z & (CODE == "T11")).sum())}
t11["first_test_delta_MINE"] = round(t11["MINE"]["T11_A2"] - t11["MINE"]["zone_A2"], 3)
res["T11_RSI6080"] = t11; log("T11", t11)
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, default=str); log("written")
