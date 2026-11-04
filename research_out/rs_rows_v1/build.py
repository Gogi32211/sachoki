"""RS_ROWS_V1 — rebuild the COOCCUR_V3 pass-1 mark matrix per year WITH (ticker, d) keys, and the RS flag. NO outcomes.
Same code path as research_out/cooccur_v3/run.py pass1 (registry, V2.load, EXTRA, TABLE), rows sorted by (ticker, d)."""
import os, sys, json, glob, gzip, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
V3D = f"{RO}/cooccur_v3"; os.chdir(V3D); sys.path.insert(0, V3D)
import numpy as np, pandas as pd, duckdb
from scipy import sparse
import importlib.util as u
s = u.spec_from_file_location("v3run", f"{V3D}/run.py"); V3 = u.module_from_spec(s); s.loader.exec_module(V3)
V2 = V3.V2
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
sig, marks, fam = V3.registry(); idx = {m: i for i, m in enumerate(marks)}; M = len(marks)
idx2 = {m: i for m, i in idx.items() if not m.startswith(("v4:", "T|")) and m.split(":")[0] not in V3.EXTRA}
json.dump({"marks": marks, "family": fam}, open(f"{H}/data/marks.json", "w"))
log("marks", M)
dc = V3._con()
for y in range(2021, 2027):
    df = V2.load(V2.PROD, y, sig); df = df[(df.d >= V3.FIRST) & (df.d <= V3.LAST)].sort_values(["ticker", "d"]).reset_index(drop=True)
    X2 = V2.to_sparse(df, sig, idx2); X2 = sparse.csr_matrix((X2.data, X2.indices, X2.indptr), shape=(len(df), M))
    key = pd.Series(np.arange(len(df)), index=pd.MultiIndex.from_arrays([df.ticker, df.d]))
    parts = [X2]
    V = dc.execute(f"select ticker, date, v4_keys from '{V3.DATA}/v4_signals.parquet' where date >= '{y}-01-01' and date <= '{y}-12-31'").fetchdf()
    V["i"] = key.reindex(pd.MultiIndex.from_arrays([V.ticker, V.date])).to_numpy(); V = V.dropna(subset=["i"])
    t = V.set_index("i").v4_keys.str.split(" ").explode(); t = t[t.fillna("") != ""]
    k = ("v4:" + t).map(idx).dropna()
    parts.append(sparse.csr_matrix((np.ones(len(k), np.int32), (k.index.to_numpy().astype(np.int64), k.to_numpy().astype(np.int64))), shape=(len(df), M)))
    for name, (path, sql) in V3.EXTRA.items():
        E = dc.execute(f"select ticker, cast(date as varchar) date, token from ({sql.format(p=path)}) where cast(date as varchar) between '{y}-01-01' and '{y}-12-31'").fetchdf()
        E["i"] = key.reindex(pd.MultiIndex.from_arrays([E.ticker, E.date.str[:10]])).to_numpy(); E = E.dropna(subset=["i"])
        kk = (name + ":" + E.token.astype(str)).map(idx); m = kk.notna()
        parts.append(sparse.csr_matrix((np.ones(int(m.sum()), np.int32), (E.i[m].to_numpy().astype(np.int64), kk[m].to_numpy().astype(np.int64))), shape=(len(df), M)))
    if glob.glob(V3.TABLE):
        E = dc.execute(f"select ticker, date, \"row\", token from '{V3.TABLE}' where date between '{y}-01-01' and '{y}-12-31'").fetchdf()
        E["i"] = key.reindex(pd.MultiIndex.from_arrays([E.ticker, E.date.str[:10]])).to_numpy(); E = E.dropna(subset=["i"])
        kk = ("T|" + E["row"] + "|" + E.token.astype(str)).map(idx); m = kk.notna()
        parts.append(sparse.csr_matrix((np.ones(int(m.sum()), np.int32), (E.i[m].to_numpy().astype(np.int64), kk[m].to_numpy().astype(np.int64))), shape=(len(df), M)))
    X = sum(parts).tocsr(); X.data[:] = 1
    sparse.save_npz(f"{H}/data/X_{y}.npz", X)
    df[["ticker", "d"]].to_parquet(f"{H}/data/keys_{y}.parquet", index=False)
    log(y, f"bars {len(df):,}", f"nnz/bar {X.nnz / max(len(df), 1):.1f}")

# ---- RS flag for every key
ETF = ["SPY", "XLK", "XLV", "XLF", "XLI", "XLB", "XLY", "XLP", "XLE", "XLU"]; px = {e: {} for e in ETF}
for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
    d = os.path.basename(p)[:10]
    if d < "2019-01-01":
        continue
    for r in json.load(gzip.open(p)):
        if r["T"] in px:
            px[r["T"]][d] = r["c"]
PX = pd.DataFrame(px).sort_index()
S2E = {"Technology": "XLK", "Healthcare": "XLV", "Financials": "XLF", "Industrials": "XLI", "Materials": "XLB",
       "Consumer Discretionary": "XLY", "Consumer Staples": "XLP", "Energy": "XLE", "Utilities": "XLU"}
smap = json.load(open(f"{ROOT}/data/sector_map.json"))
c = duckdb.connect(V2.PROD, read_only=True)
B = c.execute("""select ticker, cast(date as varchar) d, close from (select *, row_number() over (partition by ticker, date order by universe) rn
                 from bars where universe <> 'index' and date >= '2019-01-01') where rn = 1 order by ticker, date""").fetchdf(); c.close()
B["d"] = B.d.str[:10]
out = []
for tk, g in B.groupby("ticker", sort=False):
    etf = S2E.get(smap.get(tk, ""), "SPY")
    b = g.d.map(PX[etf]).to_numpy(float); cl = g.close.to_numpy(float)
    with np.errstate(invalid="ignore", divide="ignore"):
        rs = cl / b
    e = pd.Series(rs).ewm(span=200, adjust=False, min_periods=120).mean().to_numpy()
    out.append(pd.DataFrame({"ticker": tk, "d": g.d.to_numpy(), "rs": (rs > e) & ~np.isnan(e), "rs_known": ~np.isnan(e) & ~np.isnan(rs)}))
RS = pd.concat(out); RS = RS[RS.d >= "2021-07-01"]
RS.to_parquet(f"{H}/data/rs.parquet", index=False)
log("rs rows", len(RS), "share", round(float(RS.rs.mean()), 3), "known", round(float(RS.rs_known.mean()), 3))
