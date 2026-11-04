"""REGIME_VETO_V1 — book bars (hist 2004-21 + prod 2021-26, profiled families excluded) and the SPY regime calendar (SPEC.md).
NO outcomes are read."""
import os, numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)

# ---- book bars
h = pd.concat([pd.read_parquet(f"{RO}/edge_hist_v1/fires.parquet"), pd.read_parquet(f"{RO}/edge_hist_v2/fires.parquet")])
h["d"] = h.d.astype(str).str[:10]
h = h[(h.d <= "2021-09-30") & ~h.setup.str.contains("Coil-Floor") & ~h.setup.str.startswith("Washout")]
hb = h.groupby(["ticker", "d"]).setup.agg(lambda s: " ".join(sorted(set(s)))).reset_index().rename(columns={"setup": "codes"})
hb["src"] = "hist"
p = pd.read_parquet(f"{ROOT}/data/brain_edge_fires.parquet"); p["d"] = p.d.astype(str).str[:10]
p = p[p.d >= "2021-10-01"]
p["codes"] = p.codes.str.split(" ").apply(lambda xs: " ".join(x for x in xs if x and x != "🧊CF" and not x.startswith("WSH")))
pb = p[p.codes != ""].groupby(["ticker", "d"]).codes.agg(lambda s: " ".join(sorted(set(" ".join(s).split())))).reset_index()
pb["src"] = "prod"
B = pd.concat([hb, pb], ignore_index=True)
B.to_parquet(f"{H}/data/book.parquet", index=False)
print("book bars", len(B), B.groupby("src").size().to_dict(), "hist excl families checked:",
      int(hb.codes.str.contains("Coil-Floor").sum()), int(pb.codes.str.contains("🧊CF|WSH").sum()))

# ---- regime calendar
S1 = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/1h/ETF_SPY.parquet", columns=["date", "close"])
S1["d"] = S1.date.astype(str).str[:10]; S = S1.groupby("d", as_index=False).close.last()
a = duckdb.connect(f"{ROOT}/data/studio_analytics.duckdb", read_only=True)
S2 = a.execute("SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='SPY' ORDER BY date").fetchdf(); a.close()
S = pd.concat([S, S2[S2.d > S.d.max()]]).sort_values("d").reset_index(drop=True)
trend_dn = S.close < S.close.ewm(span=200, adjust=False).mean()
rv = np.log(S.close).diff().rolling(20).std() * np.sqrt(252)
vol_lo = rv <= rv.rolling(252, min_periods=120).median()
S["trend"] = np.where(trend_dn, "SPY↓", "SPY↑"); S["vol"] = np.where(vol_lo, "vol low", "vol high")
S["regime"] = trend_dn & vol_lo & rv.notna()
S = S[S.d >= "2004-01-02"].reset_index(drop=True)
ep = np.full(len(S), -1); idx = np.flatnonzero(S.regime.to_numpy()); e = 0
for j, i in enumerate(idx):
    if j and i - idx[j - 1] > 10:
        e += 1
    ep[i] = e
S["episode"] = ep
S[["d", "close", "trend", "vol", "regime", "episode"]].to_parquet(f"{H}/data/regime.parquet", index=False)
print("regime days", int(S.regime.sum()), "episodes", int(ep.max() + 1),
      S[S.regime].groupby("episode").d.agg(["first", "last", "count"]).to_dict("records"))
