"""Outcome-free: (1) parity of the k=1 port vs the DB's t_sig/z_sig/l_sig; (2) how much NEW information H/J (k=2) and
the −3 variant (k=3) carry beyond our TZ sequences (conditional entropy)."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, H)
import numpy as np, pandas as pd, duckdb
from port import port
X = duckdb.connect("/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb", read_only=True).execute("""
    SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, volume v, coalesce(t_sig,'') t, coalesce(z_sig,'') z, coalesce(l_sig,'') ls
    FROM bars WHERE universe <> 'index' AND date >= DATE '2010-01-01' AND date <= DATE '2012-12-31'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY ticker) = 1 ORDER BY ticker, date""").fetchdf()
a = {k: X[k].to_numpy(float) for k in "ohlcv"}; tk = X.ticker.to_numpy()
X["tz"] = np.where(X.t != "", X.t, X.z)
c1, w1 = port(a["o"], a["h"], a["l"], a["c"], a["v"], tk, 1)
tzp = np.array([x.replace("H", "T").replace("J", "Z") for x in c1], dtype=object)
m = (tzp != "") & (X.tz.to_numpy() != ""); par = float((tzp[m] == X.tz.to_numpy()[m]).mean())
lm = (w1 != "") | (X.ls.to_numpy() != ""); lpar = float((w1[lm] == X.ls.to_numpy()[lm]).mean())
print(f"parity k=1: TZ {par*100:.2f} % of {m.sum():,} bars | L {lpar*100:.2f} % of {lm.sum():,}")
mm = pd.DataFrame({"db": X.tz.to_numpy()[m], "port": tzp[m]}); mm = mm[mm.db != mm.port]
print("top TZ disagreements (db → port):", mm.value_counts().head(8).to_dict())
ll = pd.DataFrame({"db": X.ls.to_numpy()[lm], "port": w1[lm]}); ll = ll[ll.db != ll.port]
print("top L disagreements (db → port):", ll.value_counts().head(8).to_dict())
c2, w2 = port(a["o"], a["h"], a["l"], a["c"], a["v"], tk, 2); c3, w3 = port(a["o"], a["h"], a["l"], a["c"], a["v"], tk, 3)
same = lambda k: np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]
sh = lambda x, k: np.r_[np.full(k, "", dtype=object), x[:-k]]
tz = X.tz.to_numpy().astype(object); L = X.ls.to_numpy().astype(object)


def Hc(y, x=None):   # entropy of y (bits), or conditional entropy H(y | x)
    if x is None:
        p = pd.Series(y).value_counts(normalize=True).to_numpy(); return float(-(p * np.log2(p)).sum())
    j = pd.DataFrame({"x": x, "y": y}).value_counts(normalize=True); px = j.groupby(level=0).sum()
    return float(-(j * np.log2(j / px.reindex(j.index.get_level_values(0)).to_numpy())).sum())


ok = (c2 != "") & (c3 != "") & same(3) & (tz != "")
tz2 = np.char.add(np.char.add(sh(tz, 1).astype(str), ">"), tz.astype(str))[ok]
tz3 = np.char.add(np.char.add(sh(tz, 2).astype(str), ">"), tz2.astype(str)) if False else np.char.add(np.char.add(sh(tz, 2)[ok].astype(str), ">"), tz2)
R = {"parity_tz_k1": round(par, 4), "parity_L_k1": round(lpar, 4)}
for nm, y, x in (("HJ (k=2) | TZ[t]", c2[ok], tz[ok]), ("HJ (k=2) | TZ[t-1]>TZ[t]", c2[ok], tz2), ("HJ (k=2) | TZ[t-2..t]", c2[ok], tz3),
                 ("K3 (k=3) | TZ[t-2..t]", c3[ok], tz3), ("K3 (k=3) | TZ[t-2..t] + HJ", c3[ok], np.char.add(tz3, c2[ok].astype(str))),
                 ("W (k=2) | L[t]", w2[ok], L[ok]), ("W (k=2) | L[t-1]>L[t]", w2[ok], np.char.add(sh(L, 1)[ok].astype(str), L[ok].astype(str)))):
    h0 = Hc(y); hc = Hc(y, x); R[nm] = {"H_bits": round(h0, 3), "H_given_bits": round(hc, 3), "new_info_share": round(hc / h0, 3)}
    print(f"{nm:32s} H {h0:.2f} bits → left given {hc:.2f} bits = {hc/h0*100:4.1f} % new")
print("\nHJ (k=2) code shares:", pd.Series(c2[ok]).value_counts(normalize=True).round(3).head(12).to_dict())
json.dump(R, open(f"{H}/check.json", "w"), indent=1)
