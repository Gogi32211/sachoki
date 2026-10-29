"""Liquid CS/ADRC series 2022-26 (grouped daily, hist rule: ≥60 days with close ≥ 8 and close × avg20 vol ≥ 3e6) vs the prod DB."""
import glob, gzip, json, os, duckdb, numpy as np, pandas as pd
G = "/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d"; R = "/Users/sachoki/Desktop/sachoki-desktop/research_out/survivor_2022_26_v1"
rows = []
for f in sorted(glob.glob(f"{G}/202[2-6]-*.json.gz")):
    d = os.path.basename(f)[:10]
    for r in json.load(gzip.open(f, "rt")):
        rows.append((r.get("T"), d, r.get("c"), r.get("v")))
B = pd.DataFrame(rows, columns=["ticker", "d", "close", "volume"]).dropna(subset=["ticker"])
types = json.load(open(f"{R}/types_2022_26.json")); B = B[B.ticker.isin(types)].sort_values(["ticker", "d"])
B["avg20"] = B.groupby("ticker").volume.transform(lambda s: s.rolling(20, min_periods=20).mean())
B["liq"] = (B.close >= 8) & (B.close * B.avg20 >= 3e6)
L = B.groupby("ticker").agg(liq_days=("liq", "sum"), first=("d", "min"), last=("d", "max"), days=("d", "size"))
keep = L[L.liq_days >= 60]
c = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True)
P = c.execute("SELECT ticker, min(date)::VARCHAR f, max(date)::VARCHAR l, count(DISTINCT date) n FROM bars WHERE universe <> 'index' AND date >= '2022-01-01' GROUP BY 1").fetchdf().set_index("ticker")
K = keep.join(P, how="left")
K["status"] = np.where(K.n.isna(), "MISSING", np.where(K.n < K.days * 0.9, "PARTIAL", "OK"))
last_all = B.d.max()
K["delisted"] = K["last"] < "2026-10-01"
print("grouped rows", len(B), "· CS/ADRC tickers", B.ticker.nunique(), "· liquid ≥60 days", len(keep))
print(K.status.value_counts().to_dict())
print("MISSING by delisted:", K[K.status == "MISSING"].delisted.value_counts().to_dict())
print("PARTIAL by delisted:", K[K.status == "PARTIAL"].delisted.value_counts().to_dict())
liqdv = B[B.liq].assign(dv=lambda x: x.close * x.volume).groupby("ticker").dv.sum()
for s in ["OK", "PARTIAL", "MISSING"]:
    print(s, f"share of liquid $-volume {liqdv.reindex(K[K.status == s].index).sum() / liqdv.reindex(K.index).sum() * 100:.1f}%")
miss = K[K.status == "MISSING"].sort_values("liq_days", ascending=False)
print(miss.head(25)[["liq_days", "first", "last"]].to_string())
K.to_csv(f"{R}/census.csv")
