"""T9_SEQ3_DESC — descriptive (not sealed). User 2026-11-28: look at the two bars before each AMD T9 → a 3-bar combination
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
t9 = np.flatnonzero((code == "T9") & L500 & np.isfinite(M20) & (i_ >= 2))
t9 = t9[(tk[t9 - 2] == tk[t9]) & (code[t9 - 1] != "") & (code[t9 - 2] != "")]
yr = D[t9].astype("U4").astype(int)
F = pd.DataFrame({"d": D[t9], "tk": tk[t9], "M": M20[t9], "yr": yr,
                  "s": pd.Series(code[t9 - 2]) + "→" + pd.Series(code[t9 - 1]) + "→T9",
                  "sL": pd.Series(code[t9 - 2]) + "·" + pd.Series(lsg[t9 - 2]) + "→" + pd.Series(code[t9 - 1]) + "·" + pd.Series(lsg[t9 - 1]) + "→T9·" + pd.Series(lsg[t9])})
F["w"] = np.where(F.yr <= 2012, "04-12", np.where(F.yr <= 2021, "13-21", "22-26"))
log("T9 rows with 2 bars before", len(F), "distinct code seqs", F.s.nunique(), "with L", F.sL.nunique())

F.to_parquet(f"{H}/t9_seq3_events.parquet")
def dm(x): return x.groupby("d").M.mean().mean() if len(x) else np.nan
ix = {}
T = "T5·L5→Z4·L46→T9·L34"
x = F[F.sL == T].copy(); x["date"] = x.d
print(f"== {T}: n={len(x)} tickers={x.tk.nunique()} days={x.d.nunique()}")
for w in ("04-12", "13-21", "22-26", "ALL"):
    y = x if w == "ALL" else x[x.w == w]
    if len(y): print(f"  {w}: n={len(y):3d} mean M20 {y.M.mean():+.2f} median {y.M.median():+.2f} win(M>0) {100*(y.M>0).mean():.0f}% day-mean {dm(y):+.2f}")
yy = x.groupby("yr").M.mean(); print("  years +", f"{int((yy>0).sum())}/{len(yy)}", " top-3 removed mean", round(x.sort_values("M").iloc[:-3].M.mean(), 2))
print("  events:", "; ".join(f"{r.d} {r.M:+.1f}" for r in x.sort_values("d").itertuples())[:1500])
# rare-basket test on T9 3-bar sequences (with L): sequences with 20-100 events in 2004-12, top 20 % by mean → basket in 2013-21 / 2022-26
for col, lo, hi_ in (("sL", 20, 100), ("sL", 10, 40), ("s", 20, 100)):
    A = F[F.w == "04-12"].groupby(col).M.agg(["mean", "size"])
    rare = A[(A["size"] >= lo) & (A["size"] <= hi_)]
    top = rare[rare["mean"] >= rare["mean"].quantile(0.8)].index
    bot = rare[rare["mean"] <= rare["mean"].quantile(0.2)].index
    out = [f"{col} rare n{lo}-{hi_}: {len(rare)} seqs, top-20% {len(top)} (MINE mean {A.loc[top,'mean'].mean():+.2f} event-wtd {F[(F.w=='04-12')&F[col].isin(top)].M.mean():+.2f})"]
    for w in ("13-21", "22-26"):
        b = F[(F.w == w) & F[col].isin(top)]; c_ = F[(F.w == w) & F[col].isin(bot)]; a = F[F.w == w]
        out.append(f"{w}: top basket n={len(b)} day-mean {dm(b):+.2f} | bottom basket {dm(c_):+.2f} | all T9 {dm(a):+.2f}")
    print("  ".join(out))
