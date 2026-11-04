"""RS_OTHER_V1 — RS-intact flag on every fire of the edge-book setups outside the RS/DR-default families (SPEC.md).
NO outcomes are read. rs_intact = backend/edge_replay.py definition: close / sector ETF close (SPY when the sector is unknown or is
XLRE / XLC, as in edge_hist_v1) > EWM(span 200, min 120) of that ratio; ETF closes from massive grouped_daily_1d; causal."""
import os, sys, json, glob, gzip
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
SP = json.load(open(f"{H}/spec.json"))
F = pd.concat([pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"), pd.read_parquet(f"{RO}/edge_hist_v2/fires.parquet")])
F["d"] = F.d.astype(str).str[:10]
F = F[F.setup.isin(SP["setups"])].drop_duplicates(["setup", "ticker", "d"])
print("fires", len(F), F.setup.value_counts().to_dict())
ETF = ["SPY", "XLK", "XLV", "XLF", "XLI", "XLB", "XLY", "XLP", "XLE", "XLU"]; px = {e: {} for e in ETF}
for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
    d = os.path.basename(p)[:10]
    for r in json.load(gzip.open(p)):
        if r["T"] in px:
            px[r["T"]][d] = r["c"]
PX = pd.DataFrame(px).sort_index()
S2E = {"Technology": "XLK", "Healthcare": "XLV", "Financials": "XLF", "Industrials": "XLI", "Materials": "XLB",
       "Consumer Discretionary": "XLY", "Consumer Staples": "XLP", "Energy": "XLE", "Utilities": "XLU"}
smap = json.load(open(f"{ROOT}/data/sector_map.json"))
B = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet", columns=["ticker", "sym", "d", "close"])
B["d"] = B.d.astype(str).str[:10]
need = set(F.ticker.unique())
B = B[B.sym.isin(need)].sort_values(["ticker", "d"])
out = []
for tk, g in B.groupby("ticker", sort=False):
    sym = g.sym.iloc[-1]; etf = S2E.get(smap.get(str(sym).split("~")[0], ""), "SPY")
    b = g.d.map(PX[etf]).to_numpy(float); c = g.close.to_numpy(float)
    with np.errstate(invalid="ignore", divide="ignore"):
        rs = c / b
    e = pd.Series(rs).ewm(span=200, adjust=False, min_periods=120).mean().to_numpy()
    out.append(pd.DataFrame({"sym": g.sym.to_numpy(), "d": g.d.to_numpy(), "rs": (rs > e) & ~np.isnan(e), "rs_known": ~np.isnan(e) & ~np.isnan(rs)}))
R = pd.concat(out).drop_duplicates(["sym", "d"])
X = F.merge(R, left_on=["ticker", "d"], right_on=["sym", "d"], how="left")
print("RS matched", round(float(X.rs_known.fillna(False).mean()), 3), "RS share", round(float(X.rs.fillna(False).mean()), 3))
X[["setup", "ticker", "d", "rs", "rs_known"]].to_parquet(f"{H}/data/rs_fires.parquet", index=False)
