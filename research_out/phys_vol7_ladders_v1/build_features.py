"""PHYS_VOL7_LADDERS_V1 features — outcome-free. Runs the PRODUCTION physics (studio/bar_physics.compute) and VOL7
(vol7_build.compute_ticker) code unchanged on the 20-year DB, ticker by ticker in chunks, and stores small codes.
usage: backend/.venv/bin/python research_out/phys_vol7_ladders_v1/build_features.py"""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import numpy as np, pandas as pd, duckdb
import warnings; warnings.filterwarnings("ignore")
from studio import bar_physics as bp
import vol7_build as v7

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
DB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"; OUT = f"{H}/features"; os.makedirs(OUT, exist_ok=True)
R = {"RF": 0, "RN": 1, "RA": 2}; C3 = {"C0": 0, "C1": 1, "C2": 2}; H3 = {"H0": 0, "H1": 1, "H2": 2}; M3 = {"M0": 0, "M1": 1, "M2": 2}
K = {"K2D": -2, "K1D": -1, "K0": 0, "K1U": 1, "K2U": 2}; S = {"S3D": -2, "S2D": -1, "S0": 0, "S2U": 1, "S3U": 2}
G = {"": 0, "G1": 1, "G2": 2, "G3": 3}
con = duckdb.connect(DB, read_only=True)
tks = [r[0] for r in con.execute("SELECT DISTINCT ticker FROM bars WHERE universe <> 'index' ORDER BY 1").fetchall()]
for ci in range(0, len(tks), 400):
    path = f"{OUT}/part_{ci // 400:03d}.parquet"
    if os.path.exists(path): continue
    lst = ",".join("'" + t.replace("'", "''") + "'" for t in tks[ci:ci + 400])
    X = con.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open, high, low, close, volume, atr_14, sig_l3, sig_l4, wvf_spike FROM bars
        WHERE universe <> 'index' AND ticker IN ({lst}) QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date""").fetchdf()
    parts = []
    for tk, g in X.groupby("ticker", sort=False):
        g = g.reset_index(drop=True)
        P = bp.compute(g); V = v7.compute_ticker(g.rename(columns={"d": "date"}))
        e = P["phys_e"].fillna("")
        med = g.volume.astype(float).rolling(20).median().to_numpy()
        parts.append(pd.DataFrame({
            "ticker": tk, "d": g.d.to_numpy(), "mr": V.mr.to_numpy().astype(np.int8), "sg": V.sg.to_numpy().astype(np.int8),
            "vratio": V.ratio.to_numpy().astype(np.float32), "vmed20": med.astype(np.float32),
            "r": P["phys_r"].map(R).fillna(-1).astype(np.int8).to_numpy(), "c": P["phys_c"].map(C3).fillna(-1).astype(np.int8).to_numpy(),
            "h": P["phys_h"].map(H3).fillna(-1).astype(np.int8).to_numpy(), "m": P["phys_m"].map(M3).fillna(-1).astype(np.int8).to_numpy(),
            "e": e.str[:2].map({"E0": 0, "E1": 1, "E2": 2}).fillna(-1).astype(np.int8).to_numpy(), "estar": e.str.contains("★", regex=False).to_numpy(),
            "k": P["phys_k"].map(K).fillna(-9).astype(np.int8).to_numpy(), "s": P["phys_s"].map(S).fillna(-9).astype(np.int8).to_numpy(),
            "reg": P["phys_regime"].map({"U": 1, "D": 0}).fillna(-1).astype(np.int8).to_numpy(),
            "ad": (P["phys_ad"].fillna("") != "").to_numpy(), "gap": P["phys_gap_true"].fillna("").map(G).fillna(0).astype(np.int8).to_numpy()}))
    pd.concat(parts, ignore_index=True).to_parquet(path, index=False)
    log("chunk", ci // 400 + 1, "of", (len(tks) + 399) // 400)
duckdb.connect().execute(f"COPY (SELECT * FROM read_parquet('{OUT}/part_*.parquet')) TO '{H}/features.parquet' (FORMAT PARQUET)")
log("done")
