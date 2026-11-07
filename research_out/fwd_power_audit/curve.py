"""FWD power audit, step 1 (no forward data): empirical standard error of a window mean for REAL signals.
Every EDGE:* setup (20-year DB fires 2004-21, lake A_book60): slide windows of L trading days (step L/2), mean A of the window's
fires minus the setup's own 2004-21 mean → its spread across windows = what a forward read of that length and size would see
(sampling + the setup's own regime drift). Fit SE(n) = c · n^b by n-bin; L kept separate."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
sys.path.insert(0, os.path.join(ROOT, "backend"))
import numpy as np, pandas as pd
from analytics.engine import Store
st = Store.get(); days = np.asarray(st.days); day = np.asarray(st.day).astype(np.int64)
A = np.asarray(st.Akind["book60"], np.float64); ok = np.asarray(st.elig) & np.isfinite(A) & (np.asarray(st.Mkind["book60"]) >= 0)
lo, hi = int(np.searchsorted(days, "2004-01-02")), int(np.searchsorted(days, "2021-09-30"))
rows = []
for j, nm in enumerate(st.meta["names"]):
    if not nm.startswith("EDGE:") or st.nrows[j] < 2000:
        continue
    r = st.atom_rows(nm); r = r[ok[r]]; d = day[r]; r = r[(d >= lo) & (d <= hi)]; d = day[r]; x = A[r]
    if len(x) < 2000:
        continue
    mu = x.mean()
    for L in (60, 110, 250, 500):
        for s in range(lo, hi - L, L // 2):
            m = (d >= s) & (d < s + L)
            if m.sum() >= 20:
                rows.append((nm, L, int(m.sum()), int(len(np.unique(d[m]))), float(x[m].mean() - mu)))
D = pd.DataFrame(rows, columns=["setup", "L", "n", "days", "dev"])
D["nb"] = pd.cut(D.n, [20, 50, 100, 200, 400, 800, 1600, 3200, 10**7], right=False)
T = D.groupby(["L", "nb"], observed=True).agg(sd=("dev", "std"), k=("dev", "size"), n_med=("n", "median")).reset_index()
T = T[T.k >= 20]
fit = {}
for L, g in T.groupby("L"):
    b, a = np.polyfit(np.log(g.n_med), np.log(g.sd), 1); fit[int(L)] = {"c": float(np.exp(a)), "b": float(b)}
print(T.to_string(index=False)); print(json.dumps(fit, indent=1))
json.dump({"table": T.assign(nb=T.nb.astype(str)).to_dict("records"), "fit": fit, "setups": int(D.setup.nunique())}, open(os.path.join(H, "curve.json"), "w"), indent=1, default=float)
