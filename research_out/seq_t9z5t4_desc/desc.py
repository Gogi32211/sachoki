"""SEQ_T9Z5T4_DESC — descriptive, not sealed. User 2026-11-29 screenshot: T9·L34 → Z5·L12 → T4·L34 (bars t−2, t−1, t).
Arms fixed before outcomes: exact (codes + L) · codes only · last two bars Z5·L12 → T4·L34 · any → Z5 → T4 · every T4·L34 · every T4.
(loader copied from T9_SEQ3_DESC)
T9_SEQ3_DESC — descriptive (not sealed). User 2026-11-28: look at the two bars before each AMD T9 → a 3-bar combination
(X → Z → T9; bar t−1 is always a bear/doji Z because T9 needs it). For the 14 AMD sequences: 20-year L500 M20 of the same
3-bar code sequence (codes only, and codes + L on every bar), per window 2004-12 / 2013-21 / 2022-26; plus how much 3-bar
T9 sequences persist from 2004-12 to 2013-21 at all (rank correlation of sequence means, n ≥ 200)."""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21
from scipy.stats import spearmanr
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk; Bf = bk.B
o, c = bk.o.astype(float), bk.c.astype(float)
ent = o[np.minimum(np.arange(n) + 1, n - 1)]
i_ = np.arange(n); j_ = i_ + 20; g_ = j_ < bk.ends_of; H20 = np.full(n, np.nan); H20[g_] = (c[j_[g_]] / ent[g_] - 1) * 100
dv = c * Bf.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
k_ = L500 & np.isfinite(H20); M20 = H20 - pd.Series(H20[k_]).groupby(D[k_]).mean().reindex(D).to_numpy()
import studio.paths as P
con = duckdb.connect(); con.execute("SET memory_limit='5GB'")
code = np.full(n, "", dtype=object); lsg = np.full(n, "", dtype=object)
for src, how, w in ((f"'/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb'", "series", "date >= '2003-11-01' and date <= '2021-12-31'"),
                    (f"'{P.ANALYTICS_DB}'", "sym", "date >= '2022-01-01'")):
    con.execute(f"ATTACH {src} AS x (READ_ONLY)")
    X = con.execute(f"select ticker, cast(date as varchar) d, any_value(coalesce(nullif(t_sig,''), nullif(z_sig,''), '·')) cd, any_value(coalesce(l_sig,'')) ls from x.bars where {w} group by 1,2").fetchdf()
    con.execute("DETACH x")
    r = bk.rows_of(how, X.ticker.to_numpy(), X.d.to_numpy()); m = r >= 0
    code[r[m]] = X.cd.to_numpy()[m]; lsg[r[m]] = X.ls.to_numpy()[m]; log(how, len(X), "match", round(m.mean(), 3))
lsg = np.where(lsg == "", "–", lsg)

yr = D.astype("U4").astype(int)
ok2 = (i_ >= 2); ok2[2:] &= (tk[2:] == tk[:-2]) & (tk[2:] == tk[1:-1])
def sh(a, k):
    out = np.full(len(a), "", dtype=object); out[k:] = a[:-k]; return out
c2, c1, c0 = sh(code, 2), sh(code, 1), code
l2, l1, l0 = sh(lsg, 2), sh(lsg, 1), lsg
base = ok2 & L500 & np.isfinite(M20)
arms = {"exact T9·L34→Z5·L12→T4·L34": base & (c2 == "T9") & (l2 == "L34") & (c1 == "Z5") & (l1 == "L12") & (c0 == "T4") & (l0 == "L34"),
        "codes T9→Z5→T4": base & (c2 == "T9") & (c1 == "Z5") & (c0 == "T4"),
        "Z5·L12→T4·L34": base & (c1 == "Z5") & (l1 == "L12") & (c0 == "T4") & (l0 == "L34"),
        "any→Z5→T4": base & (c1 == "Z5") & (c0 == "T4"),
        "every T4·L34": base & (c0 == "T4") & (l0 == "L34"),
        "every T4": base & (c0 == "T4"), "all L500": base}
for k, m in arms.items():
    for w, (a, b) in {"04-12": (2004, 2012), "13-21": (2013, 2021), "22-26": (2022, 2026)}.items():
        r = np.flatnonzero(m & (yr >= a) & (yr <= b))
        if len(r) < 15: print(f"{k:30s} {w} n={len(r)}"); continue
        d = pd.Series(M20[r]).groupby(D[r]).mean(); rng = np.random.default_rng(20261124); bs = [rng.choice(d.values, len(d)).mean() for _ in range(400)]
        yy = pd.Series(M20[r]).groupby(yr[r]).mean()
        print(f"{k:30s} {w} n={len(r):6d} d={len(d):4d} | M20 {d.mean():+.2f} [{np.percentile(bs,2.5):+.2f}, {np.percentile(bs,97.5):+.2f}] med {np.median(M20[r]):+.2f} up {100*(H20[r]>0).mean():.0f}% yrs {int((yy>0).sum())}/{len(yy)}")
log("end")
