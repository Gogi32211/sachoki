"""REGIME_ANALOG_V1 step 0 — daily market-regime vector 2004-26 (no outcomes). Reads the stitched 1D frame (close, atr_14,
avg_vol_20d) and SPY; never reads returns-after-t. Per day t:
  spy_dist  = 100 (SPY close / EMA200 − 1)
  spy_vol   = 100 × stdev of SPY daily returns over t−19..t
  atr_med   = median ATR14 % over liquid names (close ≥ 8, close × avg_vol_20d ≥ 3 M)
  mom_fac   = realised momentum factor: liquid names ranked by c[t−63]/c[t−189] − 1, top − bottom decile mean of c[t]/c[t−63] − 1 (%)
  breadth   = % of liquid names with close > EMA200 (own, ≥ 200 bars of history)
Writes data/regime.parquet."""
import time
import numpy as np, pandas as pd, duckdb
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
B = pd.read_parquet(STITCHED, columns=["ticker", "d", "close", "atr_14", "avg_vol_20d"]).sort_values(["ticker", "d"]).reset_index(drop=True)
B["d"] = B.d.astype(str); log("frame", len(B))
assert not B.duplicated(["ticker", "d"]).any()
tk = B.ticker.to_numpy(); c = B.close.to_numpy(float); n = len(B)


def lagv(x, k):
    out = np.full(n, np.nan); out[k:] = x[:-k]; out[np.r_[np.ones(k, bool), tk[k:] != tk[:-k]]] = np.nan
    return out


liq = (c >= 8) & (c * B.avg_vol_20d.to_numpy(float) >= 3e6)
g = B.groupby("ticker", sort=False).close
ema = g.transform(lambda s: s.ewm(span=200, adjust=False).mean()).to_numpy()
age = B.groupby("ticker", sort=False).cumcount().to_numpy()
log("ema done")
c63, c189 = lagv(c, 63), lagv(c, 189)
form = c63 / c189 - 1; real = c / c63 - 1
D = pd.DataFrame({"d": B.d, "liq": liq, "atrp": 100 * B.atr_14.to_numpy(float) / c, "above": (c > ema).astype(float),
                  "age": age, "form": form, "real": real})
L = D[D.liq]
atr_med = L.groupby("d").atrp.median()
breadth = 100 * L[L.age >= 200].groupby("d").above.mean()
M = L[np.isfinite(L.form) & np.isfinite(L.real)].copy()
M["pr"] = M.groupby("d").form.rank(pct=True)
top = M[M.pr >= 0.9].groupby("d").real.mean(); bot = M[M.pr <= 0.1].groupby("d").real.mean()
mom = 100 * (top - bot)
log("cross-sections done")
S1 = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/1h/ETF_SPY.parquet", columns=["date", "close"])
S1["d"] = S1.date.astype(str).str[:10]; S1 = S1.groupby("d", as_index=False).close.last()
_a = duckdb.connect("/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb", read_only=True)
S2 = _a.execute("SELECT CAST(date AS VARCHAR)[:10] d, close FROM bars WHERE universe='index' AND ticker='SPY' ORDER BY date").fetchdf(); _a.close()
SP = pd.concat([S1, S2[S2.d > S1.d.max()]]).sort_values("d").set_index("d").close.astype(float)
spy_dist = 100 * (SP / SP.ewm(span=200, adjust=False).mean() - 1); spy_dist.iloc[:200] = np.nan
spy_vol = 100 * SP.pct_change().rolling(20).std()
R = pd.DataFrame({"spy_dist": spy_dist, "spy_vol": spy_vol}).join(pd.DataFrame({"atr_med": atr_med, "mom_fac": mom, "breadth": breadth}), how="inner")
R = R[(R.index >= "2004-01-02")].dropna()
R.index.name = "d"; R.reset_index().to_parquet("data/regime.parquet", index=False)
log("days", len(R), R.index.min(), R.index.max()); print(R.tail(5).round(2).to_string())
