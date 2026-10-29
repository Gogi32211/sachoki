"""Input bars for the survivor DB (user 2026-10-29 "888 tikeri cal bazashi aawyve"): the 888 MISSING symbols of census.csv,
grouped daily (split-adjusted) from 2020-01-01 for indicator warm-up (rows < 2022 are dropped after enrich) to 2026-10-28.
Warm-up stops at the last gap > 20 sessions before the symbol's 2022-26 span (guards against symbol reuse)."""
import glob, gzip, json, os, numpy as np, pandas as pd
G = "/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d"; R = os.path.dirname(os.path.abspath(__file__))
OUT = "/Volumes/QUANT_RESEARCH/source_data/surv_1d/bars_surv.parquet"
K = pd.read_csv(f"{R}/census.csv", index_col=0); K = K[K.status == "MISSING"]; S = set(K.index)
files = sorted(f for f in glob.glob(f"{G}/*.json.gz") if os.path.basename(f)[:10] >= "2020-01-01")
cal = [os.path.basename(f)[:10] for f in files]; rows = []
for f, d in zip(files, cal):
    for r in json.load(gzip.open(f, "rt")):
        if r.get("T") in S: rows.append((r["T"], d, r.get("o"), r.get("h"), r.get("l"), r.get("c"), r.get("v")))
B = pd.DataFrame(rows, columns=["ticker", "d", "open", "high", "low", "close", "volume"]).sort_values(["ticker", "d"]).reset_index(drop=True)
pos = {d: i for i, d in enumerate(cal)}; B["i"] = B.d.map(pos)
keep = []
for t, g in B.groupby("ticker", sort=False):
    first = K.at[t, "first"]; gap = g.i.diff().fillna(1).to_numpy() > 21
    pre = (g.d < first).to_numpy(); cut = np.flatnonzero(gap & (pre | (g.d == first).to_numpy()))
    keep.append(g.iloc[cut[-1]:] if len(cut) else g)
B = pd.concat(keep, ignore_index=True)
B["avg_vol_20d"] = B.groupby("ticker").volume.transform(lambda s: s.rolling(20, min_periods=1).mean())
B["sym"] = B.ticker; B = B.drop(columns="i")
B.to_parquet(OUT, index=False)
print("series", B.ticker.nunique(), "rows", len(B), "rows ≥2022", int((B.d >= "2022-01-01").sum()), "warm-up rows", int((B.d < "2022-01-01").sum()))
