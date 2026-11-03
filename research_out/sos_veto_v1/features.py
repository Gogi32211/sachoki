"""SOS_VETO_V1 features — outcome-free. Reads the stored Wyckoff SOS marks from the 20-year hist DB (production code; parity
with a fresh bar_physics.compute on 40 SOS tickers = 87/87) and the 2021-26 production DB, plus the parts of the SOS rule
for the descriptive controls. Writes data/sos.parquet: ticker, d, src (H = hist 2003-21, P = prod 2021-26), bi (bar index
in that DB's ticker series, for the 200-bar EMA warm-up), sos_ph (phys_wyc == 'SOS★'), sos_wy (wyc_phase == 'SOS'),
ad (phys_ad fresh), dn (EMA50 < EMA200), vx (wvf_spike).
usage: backend/.venv/bin/python research_out/sos_veto_v1/features.py"""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import numpy as np, pandas as pd, duckdb  # noqa: E401
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
DBS = {"H": "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb",
       "P": "/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb"}
parts = []
for src, db in DBS.items():
    con = duckdb.connect(db, read_only=True)
    tks = [r[0] for r in con.execute("SELECT DISTINCT ticker FROM bars WHERE universe <> 'index' ORDER BY 1").fetchall()]
    for ci in range(0, len(tks), 800):
        lst = ",".join("'" + t.replace("'", "''") + "'" for t in tks[ci:ci + 800])
        X = con.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, close, coalesce(wvf_spike, false) vx, phys_wyc = 'SOS★' sos_ph,
              wyc_phase = 'SOS' sos_wy, coalesce(phys_ad, '') <> '' ad FROM bars WHERE universe <> 'index' AND ticker IN ({lst})
              QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date""").fetchdf()
        g = X.groupby("ticker", sort=False).close
        e50 = g.transform(lambda s: s.ewm(span=50, adjust=False).mean()); e200 = g.transform(lambda s: s.ewm(span=200, adjust=False).mean())
        parts.append(pd.DataFrame({"ticker": X.ticker, "d": X.d, "src": src, "bi": X.groupby("ticker", sort=False).cumcount().astype(np.int32),
                                   "sos_ph": X.sos_ph.fillna(False).astype(bool), "sos_wy": X.sos_wy.fillna(False).astype(bool),
                                   "ad": X.ad.astype(bool), "dn": (e50 < e200).to_numpy(), "vx": X.vx.astype(bool)}))
        log(src, ci // 800 + 1, "of", (len(tks) + 799) // 800)
    con.close()
F = pd.concat(parts, ignore_index=True)
F.to_parquet(f"{H}/data/sos.parquet", index=False)
log("rows", len(F), F.groupby("src")[["sos_ph", "sos_wy", "ad", "dn", "vx"]].mean().round(4).to_dict())
