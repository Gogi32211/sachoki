"""Explain the 0.828 data-path gap of L34CONT_HIST_V1: edge_replay._pull keeps only rows with close >= 5 AND close*volume >= 3M
(daily $vol) BEFORE the prior-bar shift. Rebuild the event exactly that way from the studio hist DB and compare with edge_hist_v1 fires."""
import duckdb, pandas as pd, numpy as np
HDB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"
c = duckdb.connect(); c.execute(f"ATTACH '{HDB}' AS h (READ_ONLY)")
X = c.execute("""SELECT ticker, CAST(date AS VARCHAR)[:10] d, close, volume, coalesce(t_sig,'') t, coalesce(z_sig,'') z, coalesce(l_sig,'') l
                 FROM (SELECT *, row_number() OVER (PARTITION BY ticker, date ORDER BY universe) rn FROM h.bars
                       WHERE universe <> 'index' AND date <= '2021-12-31') WHERE rn = 1 ORDER BY ticker, date""").fetchdf()
F = pd.read_parquet("research_out/edge_hist_v1/fires.parquet"); F = F[F.setup == "🏆L34→L34"]; F["d"] = F.d.astype(str).str[:10]
hist = set(zip(F.ticker, F.d))
def events(df):
    g = df.groupby("ticker", sort=False); pz = g.z.shift(1).fillna(""); pl = g.l.shift(1).fillna("")
    m = (df.t == "T1") & (pz != "") & (pl == "L34") & (df.l == "L34") & df.close.between(21, 377) & (df.d >= "2004-01-02") & (df.d <= "2021-09-30")
    return set(zip(df.ticker[m], df.d[m]))
A = events(X)                                                                  # plain (my recompute)
Xf = X[(X.close >= 5) & (X.close * X.volume >= 3e6)].reset_index(drop=True)    # _pull filter first
B = events(Xf)
for nm, s in (("plain", A), ("pull-filtered", B)):
    print(f"{nm:14s} n {len(s):5d}  hist reproduced {len(s & hist) / len(hist):.3f}  recompute in hist {len(s & hist) / len(s):.3f}")
print("hist n", len(hist), "| hist not in filtered:", sorted(hist - B)[:6], "| filtered not in hist:", sorted(B - hist)[:6])
