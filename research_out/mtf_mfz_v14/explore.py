"""MTF_MFZ_V14 on 2004-2021 (descriptive). 4H / 1H packs computed in ticker chunks, last intraday value per day joined to the
daily bars; Book.adj (hbook) at the daily event bar; base = all bars in the script's own context (EMA50 > EMA200, close > EMA200)."""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, H); sys.path.insert(0, os.path.join(RO, "hist_1d_v1"))
import numpy as np, pandas as pd, duckdb
from port import pack4h, pack1h, daily
from hbook import HBook
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
I = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday"


def seg(tk):
    st = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; return st.astype(np.int64), np.r_[st[1:], len(tk)].astype(np.int64)


def intraday_last(tf, fn, cols):
    con = duckdb.connect(f"{I}/hist_{tf}.duckdb", read_only=True); tks = [r[0] for r in con.execute("SELECT DISTINCT ticker FROM bars ORDER BY 1").fetchall()]
    out = []
    for i in range(0, len(tks), 400):
        ch = tks[i:i + 400]; lst = ",".join(f"'{t}'" for t in ch)
        X = con.execute(f"SELECT ticker, CAST(date AS DATE)::VARCHAR d, open o, high h, low l, close c FROM bars WHERE ticker IN ({lst}) ORDER BY ticker, date").fetchdf()
        st, en = seg(X.ticker.to_numpy()); R = fn(*(X[k].to_numpy(float) for k in "ohlc"), st, en)
        R = pd.DataFrame(R.reshape(len(X), -1), columns=cols); R["ticker"] = X.ticker.to_numpy(); R["d"] = X.d.to_numpy()
        out.append(R.groupby(["ticker", "d"], sort=False).tail(1))
    con.close(); return pd.concat(out, ignore_index=True)


P4 = intraday_last("4h", pack4h, ["s4", "struct4", "mfz4", "mfzr4", "mom4"]); log("4H packs", len(P4))
P1 = intraday_last("1h", pack1h, ["s1"]); log("1H packs", len(P1))
X = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute(
    "SELECT ticker, CAST(date AS VARCHAR)[:10] d, close c FROM bars WHERE universe <> 'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date").fetchdf()
X = X.merge(P4, on=["ticker", "d"], how="left").merge(P1, on=["ticker", "d"], how="left"); del P4, P1
X = X.sort_values(["ticker", "d"]).reset_index(drop=True); st, en = seg(X.ticker.to_numpy())
f = lambda k: X[k].to_numpy(float)
D = daily(f("c"), f("s4"), np.nan_to_num(f("struct4")), np.nan_to_num(f("mfzr4")), np.nan_to_num(f("mfz4")), f("s1"), st, en)
for j, nm in enumerate(["reset", "arm", "tce", "tcbr", "mfz", "mfr", "total"]):
    X[nm] = D[:, j]
log("daily machine done", {k: int((X[k] > 0).sum()) for k in ("reset", "arm", "tce", "tcbr", "mfz", "mfr")})
Bk = HBook(seed=20261122, first="2004-01-02", last="2021-09-30"); el = np.flatnonzero(Bk.ok); A = np.full(Bk.n, np.nan); A[el] = Bk.adj(el)
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D])); hi = pos.reindex(pd.MultiIndex.from_arrays([X.ticker, X.d])).to_numpy()
ok = np.isfinite(hi); ii = np.where(ok, hi, 0).astype(np.int64); x = np.where(ok, A[ii], np.nan); band = np.where(ok, Bk.band[ii], -1)
# context base: EMA50 > EMA200 and close > EMA200 on daily bars (recomputed with pandas)
g = X.groupby("ticker", sort=False).c
e50 = g.transform(lambda s: s.ewm(span=50, adjust=False).mean()).to_numpy(); e200 = g.transform(lambda s: s.ewm(span=200, adjust=False).mean()).to_numpy()
ctx = (e50 > e200) & (X.c.to_numpy() > e200) & (X.groupby("ticker", sort=False).cumcount().to_numpy() >= 200) & np.isfinite(X.total.to_numpy()) & (X.total.to_numpy() > 0)
d = X.d.to_numpy(); y = d.astype("U4"); half = np.where(d <= "2012-12-31", "A", "B"); tot = X.total.to_numpy()
R = {}
evs = {"context base (EMA50>EMA200, close>EMA200)": ctx, "RESET": X.reset > 0, "ARM": X.arm > 0, "TCE": X.tce > 0, "TCBR": X.tcbr > 0,
       "4H MFZ marker": X.mfz > 0, "4H MFZ RELEASE marker": X.mfr > 0, "MFR in context": (X.mfr > 0) & ctx,
       "context & total >= 75 (no cycle)": ctx & (tot >= 75), "context & total <= 40": ctx & (tot <= 40)}
for nm, m in evs.items():
    m = np.asarray(m, bool) & np.isfinite(x)
    if m.sum() == 0: continue
    yy = pd.Series(x[m]).groupby(y[m]).mean()
    R[nm] = {"n": int(m.sum()), "mean": round(float(x[m].mean()), 3), "A": round(float(x[m & (half == "A")].mean()), 3), "B": round(float(x[m & (half == "B")].mean()), 3),
             "years_pos": f"{int((yy > 0).sum())}/{len(yy)}",
             "bands": {lab: round(float(x[m & (band == b)].mean()), 3) for b, lab in ((0, "$8-21"), (1, "$21-89"), (2, "$89+")) if (m & (band == b)).sum() >= 30}}
    print(f"  {nm:44s} {R[nm]}")
m = ctx & np.isfinite(x); R["score_buckets_in_context"] = {f"{lo}-{hi_}": round(float(x[m & (tot >= lo) & (tot <= hi_)].mean()), 3) for lo, hi_ in ((0, 39), (40, 59), (60, 74), (75, 89), (90, 100)) if (m & (tot >= lo) & (tot <= hi_)).sum() >= 100}
print("  score buckets in context:", R["score_buckets_in_context"])
json.dump(R, open(f"{H}/explore.json", "w"), indent=1)
