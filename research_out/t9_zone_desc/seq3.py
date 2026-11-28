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
def dm(x): return x.groupby("d").M.mean().mean() if len(x) else np.nan
base = {w: round(dm(F[F.w == w]), 2) for w in ("04-12", "13-21", "22-26")}
print("ALL T9 day-mean", base)
def tab(col, keys):
    out = []
    for k in keys:
        x = F[F[col] == k]; row = {"seq": k, "n": len(x)}
        for w in ("04-12", "13-21", "22-26"):
            y = x[x.w == w]; row[w] = (round(dm(y), 2) if len(y) >= 30 else None, len(y))
        yy = x[x.w != "22-26"].groupby("yr").M.mean(); row["yrs+"] = f"{int((yy > 0).sum())}/{len(yy)}"
        out.append(row)
    return out
AMD = [("Z2G","L46","Z2","L5","L34"),("Z10","L12","Z6","L46","L12"),("T1","L12","Z5","L12","L12"),("T6","L3","Z3","L25","L34"),
       ("Z5","L3","Z2G","L5","L12"),("T6","L3","Z3","L46","L12"),("T5","L5","Z4","L46","L34"),("T2","L12","Z1","L46","L34"),
       ("T12","L5","Z1G","L46","L12"),("Z10","L12","Z11","L3","L34"),("Z3","L46","Z2G","L5","L12"),("Z2G","L46","Z2","L25","L34"),
       ("T2G","L3","Z1G","L46","L12"),("Z1G","L46","Z6","L5","L34"),("T2G","L34","Z1G","L46","L12")]
ks = list(dict.fromkeys(f"{a}→{c_}→T9" for a, _, c_, _, _ in AMD))
ksL = list(dict.fromkeys(f"{a}·{b}→{c_}·{d}→T9·{e}" for a, b, c_, d, e in AMD))
res = {"base": base, "codes": tab("s", ks), "codes_L": tab("sL", ksL)}
for name in ("codes", "codes_L"):
    print(f"\n== AMD sequences, {name} ==")
    for r in res[name]:
        print(f"{r['seq']:38s} n={r['n']:6d} | 04-12 {r['04-12']} | 13-21 {r['13-21']} | 22-26 {r['22-26']} | yrs {r['yrs+']}")
# persistence: does a 3-bar T9 sequence that is good in 2004-12 stay good in 2013-21?
for col, mn in (("s", 200), ("sL", 100)):
    a = F[F.w == "04-12"].groupby(col).filter(lambda x: len(x) >= mn).groupby(col).apply(dm)
    b = F[F.w == "13-21"].groupby(col).filter(lambda x: len(x) >= mn).groupby(col).apply(dm)
    j = a.index.intersection(b.index)
    if len(j) >= 10:
        rho = spearmanr(a[j], b[j]).correlation
        top = a[j].sort_values(ascending=False).index[:max(3, len(j) // 5)]
        res[f"persist_{col}"] = {"n_seq": int(len(j)), "rho": round(float(rho), 3), "top20%_MINE": round(float(a[top].mean()), 2), "top20%_VERIFY": round(float(b[top].mean()), 2)}
        print(f"\npersistence {col}: {len(j)} sequences (n≥{mn} each window) Spearman 04-12 vs 13-21 = {rho:+.3f}; top-20% in 04-12 {a[top].mean():+.2f} → 13-21 {b[top].mean():+.2f}")
json.dump(res, open(f"{H}/SEQ3_RESULT.json", "w"), indent=1, ensure_ascii=False, default=str)
log("end")
