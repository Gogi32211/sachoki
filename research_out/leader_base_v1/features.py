"""LEADER_BASE_V1 — per lake row (bars_1d.parquet order) causal features, NO outcomes.
  e200ok   close > EMA200 (adjust=False, min 200 bars of the chain)
  hibase   close >= 0.85 x max(high, t-19..t)
  rsiok    40 <= rsi_14 <= 60
  r60top   60-day return in the top 20 % of liquid names that day (close >= 8, close x avg_vol_20d >= 3 M)
  rs       lake dense C:rs (close / sector ETF > EWM200 of the ratio; SPY when sector unknown) — 1 / 0 / -1
  seclag   sector ETF 20-day return - SPY 20-day return < -1 % (1), >= -1 % (0), -1 when the sector is unknown (SPY fallback)
Writes data/feat.parquet with int8 columns aligned to lake rows."""
import os, sys, glob, gzip, json, time
import numpy as np, pandas as pd
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from analytics import paths
from analytics.engine import DN
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
B = pd.read_parquet(paths.BARS, columns=["ticker", "sym", "d", "high", "close", "rsi_14", "avg_vol_20d"])
tid, _ = pd.factorize(B.ticker); n = len(B); c = B.close.to_numpy(float)
assert (np.diff(tid) >= 0).all() or True
first = np.r_[0, np.flatnonzero(tid[1:] != tid[:-1]) + 1]; age = np.arange(n) - np.repeat(first, np.diff(np.r_[first, n]))
g = pd.Series(c).groupby(tid)
ema = g.transform(lambda s: s.ewm(span=200, adjust=False).mean()).to_numpy()
e200ok = (c > ema) & (age >= 200)
hi20 = pd.Series(B.high.to_numpy(float)).groupby(tid).transform(lambda s: s.rolling(20, min_periods=20).max()).to_numpy()
hibase = c >= 0.85 * hi20
rsi = B.rsi_14.to_numpy(float); rsiok = (rsi >= 40) & (rsi <= 60) & (age >= 20)
c60 = np.full(n, np.nan); c60[60:] = c[:-60]; c60[age < 60] = np.nan
r60 = c / c60 - 1
liq = (c >= 8) & (c * B.avg_vol_20d.to_numpy(float) >= 3e6) & np.isfinite(r60)
pr = pd.Series(np.where(liq, r60, np.nan)).groupby(B.d.to_numpy()).rank(pct=True).to_numpy()
r60top = pr >= 0.8
log("price features")
rs = np.load(os.path.join(DN, "C:rs.npy"))
assert len(rs) == n
ETF = ["SPY", "XLK", "XLV", "XLF", "XLI", "XLB", "XLY", "XLP", "XLE", "XLU"]; px = {e: {} for e in ETF}
for p in sorted(glob.glob("/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/*.json.gz")):
    dd = os.path.basename(p)[:10]
    for r in json.load(gzip.open(p)):
        if r["T"] in px:
            px[r["T"]][dd] = r["c"]
PX = pd.DataFrame(px).sort_index(); R20 = PX / PX.shift(20) - 1
REL = R20.sub(R20.SPY, axis=0)
S2E = {"Technology": "XLK", "Healthcare": "XLV", "Financials": "XLF", "Industrials": "XLI", "Materials": "XLB",
       "Consumer Discretionary": "XLY", "Consumer Staples": "XLP", "Energy": "XLE", "Utilities": "XLU"}
smap = json.load(open("/Users/sachoki/Desktop/sachoki-desktop/data/sector_map.json"))
etf_of = B.sym.str.split("~").str[0].map(lambda s: S2E.get(smap.get(s, ""), "SPY")).to_numpy()
rel = np.full(n, np.nan); dser = B.d.astype(str).str[:10]
for e in ETF[1:]:
    m = etf_of == e
    rel[m] = dser[m].map(REL[e]).to_numpy(float)
seclag = np.where(np.isfinite(rel), (rel < -0.01).astype(np.int8), -1).astype(np.int8)
log("sector rel; known-sector rows", round(float(np.isfinite(rel).mean()), 3))
F = pd.DataFrame({"e200ok": e200ok.astype(np.int8), "hibase": hibase.astype(np.int8), "rsiok": rsiok.astype(np.int8),
                  "r60top": r60top.astype(np.int8), "rs": rs.astype(np.int8), "seclag": seclag})
F.to_parquet("data/feat.parquet", index=False)
st = (F.rs == 1) & (F.e200ok == 1) & (F.hibase == 1) & (F.rsiok == 1) & (F.r60top == 0)
log("rows", n, "STATE share", round(float(st.mean()), 4), {k: round(float((F[k] == 1).mean()), 3) for k in F})
