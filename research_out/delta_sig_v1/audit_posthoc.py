"""POST-HOC magnitude audit of DELTA_SIG_V1 H2 (spring) — run after the sealed result; cannot change the verdict."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, logging; logging.disable(logging.WARNING)
from book2 import Book21
SPEC = json.load(open(f"{H}/spec.json")); W = SPEC["windows"]
bk = Book21(first="2004-01-02", last="2026-12-31"); M2 = bk.market_excess()
E = pd.read_parquet(f"{H}/data/rows.parquet"); row = E.row.to_numpy(np.int64); n = len(E)
win = np.full(n, "", dtype=object)
for k in W: win[bk.in_window(row, *W[k])] = k
M = np.where(bk.ok[row] & (win != ""), M2[row], np.nan)
dd = pd.factorize(E.d, sort=True)[0]; yr = E.d.str[:4].astype(int).to_numpy(); band = bk.band[row].astype(np.int64)
aq = np.minimum(np.searchsorted(bk.qs, bk.atrp[row]), 4); rk = pd.Series(E.r60.to_numpy(float)).groupby(dd).rank(pct=True).to_numpy()
r60t = np.where(np.isfinite(rk), np.minimum((rk * 3).astype(int), 2), 3)
_, CI = np.unique(((dd.astype(np.int64) * 3 + band) * 5 + aq) * 4 + r60t, return_inverse=True); K = CI.max() + 1
def xv(Y, ctl):
    ok = np.isfinite(Y) & ctl; s = np.bincount(CI[ok], Y[ok], K); k = np.bincount(CI[ok], minlength=K); return Y - np.where(k >= 2, s / np.maximum(k, 1), np.nan)[CI]
arm = E.spring.to_numpy(bool); out = {}
lo, hi = np.nanpercentile(M, [1, 99]); Mw = np.clip(M, lo, hi)
for nm, Y in (("raw", M), ("winsor_1_99", Mw)):
    x = xv(Y, ~arm)
    for w in ("MINE", "VERIFY", "HOLDOUT"):
        m = arm & (win == w) & np.isfinite(x); out[f"{nm}_{w}"] = round(float(x[m].mean()), 3)
x = xv(M, ~arm); m = arm & np.isfinite(x)
mv = m & (win == "VERIFY"); out["VERIFY_ex2020"] = round(float(x[mv & (yr != 2020)].mean()), 3)
out["MV_ex_2008_09_2020"] = round(float(x[m & (win != "HOLDOUT") & ~np.isin(yr, [2008, 2009, 2020])].mean()), 3)
t = pd.Series(x[m & (win != "HOLDOUT")]).groupby(E.sym.to_numpy()[m & (win != "HOLDOUT")]).sum().sort_values(ascending=False)
keep = ~np.isin(E.sym.to_numpy(), t.index[:20]); out["MV_drop_top20_syms"] = round(float(x[m & (win != "HOLDOUT") & keep].mean()), 3)
out["MV_hit_rate_x_pos%"] = round(float((x[m & (win != "HOLDOUT")] > 0).mean() * 100), 1)
out["MV_share_from_top_5pct_rows"] = round(float(np.sort(x[m & (win != "HOLDOUT")])[::-1][:int(0.05 * (m & (win != 'HOLDOUT')).sum())].sum() / x[m & (win != "HOLDOUT")].sum()), 2)
ab = E.absorb_bull.to_numpy(bool) & ~arm; xa = xv(M, ~arm); mm = ab & np.isfinite(xa) & (win != "HOLDOUT")
out["absorb_bull_not_spring_MV_vs_nonspring"] = round(float(xa[mm].mean()), 3)
dv = E.div_bull.to_numpy(bool) & ~arm; md = dv & np.isfinite(xa) & (win != "HOLDOUT")
out["div_bull_not_spring_MV"] = round(float(xa[md].mean()), 3)
print(json.dumps(out, indent=1)); json.dump(out, open(f"{H}/AUDIT_POSTHOC.json", "w"), indent=1)
