"""Z2_STAIR_DESC — descriptive, not sealed. User 2026-11-29 screenshot: two bear bars, the second opens at the first one's close and
closes lower (body directly under the previous body) = Z2 (Z2G when it opens below the previous close). Fixed before outcomes:
  arms: every Z2 · every Z2G · Z2 after Z2 (two step-downs) · Z2/Z2G run of 3 (three step-downs) · run of 3 ∧ RSI < 30 · every bear bar.
Liquid-500, M20 = h20 − same-day L500 mean, windows 2004-12 / 2013-21 / 2022-26, day-mean with 95 % day bootstrap."""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk; Bf = bk.B
o, c = bk.o.astype(float), bk.c.astype(float); idx = np.arange(n)
ent = o[np.minimum(idx + 1, n - 1)]; j = idx + 20; g = j < bk.ends_of; H20 = np.full(n, np.nan); H20[g] = (c[j[g]] / ent[g] - 1) * 100
dv = c * Bf.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
k_ = L500 & np.isfinite(H20); M20 = H20 - pd.Series(H20[k_]).groupby(D[k_]).mean().reindex(D).to_numpy()
import studio.paths as P
con = duckdb.connect(); z = np.full(n, "", dtype=object)
for src, how, w in (("'/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb'", "series", "date <= '2021-12-31'"), (f"'{P.ANALYTICS_DB}'", "sym", "date >= '2022-01-01'")):
    con.execute(f"ATTACH {src} AS x (READ_ONLY)")
    X = con.execute(f"select ticker, cast(date as varchar) d, any_value(coalesce(z_sig,'')) z from x.bars where {w} and date >= '2003-11-01' group by 1,2").fetchdf(); con.execute("DETACH x")
    r = bk.rows_of(how, X.ticker.to_numpy(), X.d.to_numpy()); m = r >= 0; z[r[m]] = X.z.to_numpy()[m]
prv = lambda a, k: np.r_[np.zeros(k, bool), a[:-k]] & np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]
Z2, Z2G = z == "Z2", z == "Z2G"; ST = Z2 | Z2G
dc = np.r_[np.nan, np.diff(c)]; dc[np.r_[True, tk[1:] != tk[:-1]]] = np.nan
ew = lambda s: s.groupby(tk).transform(lambda x: x.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean())
RSI = (100 - 100 / (1 + ew(pd.Series(np.clip(dc, 0, None))) / ew(pd.Series(np.clip(-dc, 0, None))))).to_numpy()
RUN3 = ST & prv(ST, 1) & prv(ST, 2)
arms = {"every bear bar": c < o, "every Z2": Z2, "every Z2G": Z2G, "Z2 after Z2 (2 steps)": Z2 & prv(Z2, 1), "Z2/Z2G run of 3": RUN3,
        "run of 3 ∧ RSI<30": RUN3 & (RSI < 30), "run of 4": RUN3 & prv(ST, 3)}
yr = D.astype("U4").astype(int)
for k, m in arms.items():
    for w, (a, b) in {"04-12": (2004, 2012), "13-21": (2013, 2021), "22-26": (2022, 2026)}.items():
        r = np.flatnonzero(m & L500 & np.isfinite(M20) & (yr >= a) & (yr <= b))
        if len(r) < 40: print(f"{k:24s} {w} n={len(r)}"); continue
        d = pd.Series(M20[r]).groupby(D[r]).mean(); rng = np.random.default_rng(20261124); bs = [rng.choice(d.values, len(d)).mean() for _ in range(400)]
        yy = pd.Series(M20[r]).groupby(yr[r]).mean()
        print(f"{k:24s} {w} n={len(r):7d} d={len(d):4d} | M20 {d.mean():+.2f} [{np.percentile(bs, 2.5):+.2f}, {np.percentile(bs, 97.5):+.2f}] med {np.median(M20[r]):+.2f} up {100*(H20[r]>0).mean():.0f}% yrs {int((yy>0).sum())}/{len(yy)}")
log("end")
