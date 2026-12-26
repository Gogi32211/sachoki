"""CONF_HIST_V1 build: frozen conf_score.py core score on the stitched 1D DB (hist <=2021 + prod >=2022), chunked by ticker.
Writes data/conf_hist.parquet (ticker, d, open, high, low, close, conf)."""
import os, sys, time
import numpy as np, pandas as pd, duckdb
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import conf_score as cs
H = os.path.dirname(os.path.abspath(__file__)); OUT = f"{H}/data/conf_hist.parquet"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
Q = cs.cells(); feats = set(Q.a) | set(Q.b)
raw = cs.needed_raw_columns(include_ext=False)
rawsel = ", ".join(f'coalesce(CAST("{c}" AS TINYINT),0) AS "{c}"' for c in raw)
SEL = (f"ticker, CAST(date AS VARCHAR)[:10] d, open, high, low, close, rsi_14, cci_20, coalesce(t_sig,'') tt, coalesce(z_sig,'') zz, "
       f"coalesce(l_sig,'') ll, coalesce(bar_gap_class,'') gap, coalesce(vol_bucket,'') vb, coalesce(wyc_phase,'') wp, "
       f"coalesce(setup_tokens,'') sut, coalesce(context_tokens,'') cxt, {rawsel}")
con = duckdb.connect(); con.execute("SET memory_limit='6GB'"); con.execute("SET threads=6")
FILL = "--fill" in sys.argv                      # 2026-12-26: the symbols the app DB lacks (backend/hist_build/fill_input.py), same score
FD = "/Volumes/QUANT_RESEARCH/source_data/fill_1d"
if FILL: OUT = f"{FD}/conf_fill.parquet"
con.execute(f"ATTACH '{FD}/studio_analytics_fill.duckdb' AS h (READ_ONLY)" if FILL else "ATTACH '/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb' AS h (READ_ONLY)")
con.execute("ATTACH '/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb' AS p (READ_ONLY)")
TK = [r[0] for r in con.execute("""SELECT DISTINCT ticker FROM (SELECT ticker FROM h.bars WHERE universe<>'index' UNION SELECT ticker FROM p.bars WHERE universe<>'index') ORDER BY 1""").fetchall()]
if FILL: TK = [r[0] for r in con.execute("SELECT DISTINCT ticker FROM h.bars ORDER BY 1").fetchall()]
log("tickers", len(TK), "cells", len(Q), "features", len(feats), "raw cols", len(raw))


def score(df):
    F = cs.build_features(df, feats); n = len(df)
    best = {"BULL": {}, "BEAR": {}}
    for r in Q.itertuples(index=False):
        if r.a not in F or r.b not in F: continue
        m = F[r.a] & F[r.b]
        if not m.any(): continue
        cand = np.where(m, float(r.ps), 0.0)
        for f in (r.a, r.b):
            prev = best[r.dir].get(f)
            best[r.dir][f] = cand if prev is None else np.where(np.abs(cand) > np.abs(prev), cand, prev)
    s = np.zeros(n)
    for arr in best["BULL"].values(): s += np.maximum(arr, 0)
    for arr in best["BEAR"].values(): s += np.minimum(arr, 0)
    return s


parts = []; CH = 400
for k in range(0, len(TK), CH):
    tl = TK[k:k + CH]; con.execute("CREATE OR REPLACE TEMP TABLE tl AS SELECT unnest(?) ticker", [tl])
    df = con.execute(f"""SELECT * FROM (
        SELECT {SEL} FROM h.bars WHERE universe<>'index' AND {'true' if FILL else "date<='2021-12-31'"} AND ticker IN (SELECT ticker FROM tl)
          QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe)=1
        UNION ALL
        SELECT {SEL} FROM p.bars WHERE universe<>'index' AND {'false' if FILL else "date>='2022-01-01'"} AND ticker IN (SELECT ticker FROM tl)
          QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe)=1) ORDER BY ticker, d""").fetchdf()
    if not len(df): continue
    df["conf"] = score(df).astype(np.float32)
    parts.append(df[["ticker", "d", "open", "high", "low", "close", "conf"]])
    if (k // CH) % 5 == 0: log(f"chunk {k // CH + 1}/{(len(TK) + CH - 1) // CH}", len(df))
R = pd.concat(parts, ignore_index=True); R.to_parquet(OUT, index=False)
log("written", len(R), "rows; share conf!=0", round(float((R.conf != 0).mean()), 4))
