"""Follow-up to tzl_corr.py: the TZ-vs-geometry disagreements are 100 % exact ties (open or close == the previous body's
top/bottom; the TZ engine counts a tie as outside, the Pine as inside). Describe ties within TZ code, halves A/B."""
import os, sys
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend"); sys.path.insert(0, os.path.join(RO, "hist_1d_v1"))
import numpy as np, pandas as pd, duckdb
from hbook import HBook
X = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute("""
    SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, close c, coalesce(t_sig,'') t, coalesce(z_sig,'') z
    FROM bars WHERE universe <> 'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date""").fetchdf()
tk = X.ticker.to_numpy(); o = X.o.to_numpy(float); c = X.c.to_numpy(float); same = np.r_[False, tk[1:] == tk[:-1]]
po = np.r_[np.nan, o[:-1]]; pc = np.r_[np.nan, c[:-1]]
X["c_eq_prev_open"] = same & (c == po); X["o_eq_prev_close"] = same & (o == pc)
X["c_eq_prev_close"] = same & (c == pc); X["o_eq_prev_open"] = same & (o == po)
X["tz"] = np.where(X.t != "", X.t, X.z)
Bk = HBook(seed=20261118, first="2004-01-02", last="2021-09-30"); el = np.flatnonzero(Bk.ok); A = np.full(Bk.n, np.nan); A[el] = Bk.adj(el)
pos = pd.Series(np.arange(Bk.n), index=pd.MultiIndex.from_arrays([Bk.tk, Bk.D]))
hi = pos.reindex(pd.MultiIndex.from_arrays([X.ticker, X.d])).to_numpy(); ok = np.isfinite(hi)
X["adj"] = np.where(ok, A[np.where(ok, hi, 0).astype(np.int64)], np.nan); X = X[np.isfinite(X.adj) & (X.tz != "")].copy()
X["half"] = np.where(X.d <= "2012-12-31", "A", "B"); X["band"] = Bk.band[hi[np.isfinite(hi)].astype(np.int64)][:0] if False else 0
for f in ("c_eq_prev_open", "o_eq_prev_close", "c_eq_prev_close", "o_eq_prev_open"):
    t = X.groupby([f, "half"]).adj.agg(["mean", "size"]).unstack("half").round(2)
    print(f"\n=== {f}"); print(t.to_string())
    w = X.groupby(["tz", f, "half"]).adj.mean().unstack([f, "half"])
    if (True, "A") in w.columns:
        d = pd.DataFrame({"A": w[(True, "A")] - w[(False, "A")], "B": w[(True, "B")] - w[(False, "B")]}).dropna().round(2)
        n = X[X[f]].groupby("tz").size(); d["n_tie"] = n; d = d[d.n_tie >= 300]
        print(f"within-TZ tie − no-tie (codes with ≥300 ties): both halves > 0 in {int(((d.A > 0) & (d.B > 0)).sum())}/{len(d)}; "
              f"median A {d.A.median():+.2f} B {d.B.median():+.2f}")
