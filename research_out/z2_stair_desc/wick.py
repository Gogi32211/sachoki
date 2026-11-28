"""Z2_WICK_DESC (wick.py) — descriptive, not sealed. User 2026-11-29 "ki, shevamowmot ↓↑▼ + Z2 20 welze": the screenshot pair = W2 ↓↑▼
(bar 1 lower-dominant wick, bar 2 upper-dominant wick, bar-2 body wholly below bar-1 body; backend/wick2.py rule, vectorised) on a Z2 bar.
Arms fixed before outcomes: ↓↑▼ · ↓↑▼ strict (WP↓) · ↓↑▼ both bear · ↓↑▼ ∧ Z2 · ↓↑▼ ∧ Z2 ∧ strict · Z2 without ↓↑ · the mirror ↑↓▲ ∧ T2 (control).
(file copied from Z2_STAIR_DESC)
Z2_STAIR_DESC — descriptive, not sealed. User 2026-11-29 screenshot: two bear bars, the second opens at the first one's close and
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
o, h, l, c = (x.astype(float) for x in (bk.o, bk.h, bk.l, bk.c)); idx = np.arange(n)
ent = o[np.minimum(idx + 1, n - 1)]; j = idx + 20; g = j < bk.ends_of; H20 = np.full(n, np.nan); H20[g] = (c[j[g]] / ent[g] - 1) * 100
dv = c * Bf.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
k_ = L500 & np.isfinite(H20); M20 = H20 - pd.Series(H20[k_]).groupby(D[k_]).mean().reindex(D).to_numpy()
import studio.paths as P
con = duckdb.connect(); z = np.full(n, "", dtype=object); t = np.full(n, "", dtype=object)
for src, how, w in (("'/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb'", "series", "date <= '2021-12-31'"), (f"'{P.ANALYTICS_DB}'", "sym", "date >= '2022-01-01'")):
    con.execute(f"ATTACH {src} AS x (READ_ONLY)")
    X = con.execute(f"select ticker, cast(date as varchar) d, any_value(coalesce(z_sig,'')) z, any_value(coalesce(t_sig,'')) t from x.bars where {w} and date >= '2003-11-01' group by 1,2").fetchdf(); con.execute("DETACH x")
    r = bk.rows_of(how, X.ticker.to_numpy(), X.d.to_numpy()); m = r >= 0; z[r[m]] = X.z.to_numpy()[m]; t[r[m]] = X.t.to_numpy()[m]
prv = lambda a, k: np.r_[np.zeros(k, bool), a[:-k]] & np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]
Z2, Z2G = z == "Z2", z == "Z2G"; ST = Z2 | Z2G
dc = np.r_[np.nan, np.diff(c)]; dc[np.r_[True, tk[1:] != tk[:-1]]] = np.nan
ew = lambda s: s.groupby(tk).transform(lambda x: x.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean())
RSI = (100 - 100 / (1 + ew(pd.Series(np.clip(dc, 0, None))) / ew(pd.Series(np.clip(-dc, 0, None))))).to_numpy()

same1 = np.r_[False, tk[1:] == tk[:-1]]
pc = np.r_[np.nan, c[:-1]]; pc[~same1] = np.nan
tr = np.where(np.isfinite(pc), np.maximum.reduce([h - l, np.abs(h - pc), np.abs(l - pc)]), h - l)
ATR = pd.Series(tr).groupby(tk).transform(lambda x: x.ewm(alpha=1 / 14, adjust=False).mean()).to_numpy()
top, bot = np.maximum(o, c), np.minimum(o, c); U, Dn, Rg = h - top, bot - l, h - l
a = np.r_[np.nan, ATR[:-1]]
P = lambda x: np.r_[np.nan, x[:-1]]
dom = lambda w, x, r: (w >= 1.5 * x) & (w >= 0.20 * r) & (w >= 0.15 * a)
ok2 = same1 & (Rg > 0) & (P(Rg) > 0) & (a > 0)
DU = ok2 & dom(P(Dn), P(U), P(Rg)) & dom(U, Dn, Rg)                 # ↓↑
UD = ok2 & dom(P(U), P(Dn), P(Rg)) & dom(Dn, U, Rg)                 # ↑↓
e_ = 0.1 * a
DOWNPOS = (top <= P(bot) + e_) & (bot < P(bot)); UPPOS = (bot >= P(top) - e_) & (top > P(top))
STR_DU = DU & (P(Dn) / P(Rg) >= 0.4) & (U / Rg >= 0.4) & ((P(top) - P(bot)) / P(Rg) <= 0.55) & ((top - bot) / Rg <= 0.55)
BB = (c < o) & (P(c) < P(o))
A = DU & DOWNPOS
Z2b = z == "Z2"
arms = {"every bear bar": c < o, "every Z2": Z2b, "Z2 without ↓↑": Z2b & ~DU, "↓↑▼": A, "↓↑▼ strict (WP↓)": A & STR_DU, "↓↑▼ both bear": A & BB,
        "↓↑▼ ∧ Z2": A & Z2b, "↓↑▼ ∧ Z2 ∧ strict": A & Z2b & STR_DU, "mirror ↑↓▲ ∧ T2": UD & UPPOS & (t == "T2")}
yr = D.astype("U4").astype(int)
for k, m in arms.items():
    for w, (a, b) in {"04-12": (2004, 2012), "13-21": (2013, 2021), "22-26": (2022, 2026)}.items():
        r = np.flatnonzero(m & L500 & np.isfinite(M20) & (yr >= a) & (yr <= b))
        if len(r) < 40: print(f"{k:26s} {w} n={len(r)}"); continue
        d = pd.Series(M20[r]).groupby(D[r]).mean(); rng = np.random.default_rng(20261124); bs = [rng.choice(d.values, len(d)).mean() for _ in range(400)]
        yy = pd.Series(M20[r]).groupby(yr[r]).mean()
        print(f"{k:26s} {w} n={len(r):7d} d={len(d):4d} | M20 {d.mean():+.2f} [{np.percentile(bs, 2.5):+.2f}, {np.percentile(bs, 97.5):+.2f}] med {np.median(M20[r]):+.2f} up {100*(H20[r]>0).mean():.0f}% yrs {int((yy>0).sum())}/{len(yy)}")
log("end")
