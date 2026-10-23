"""COMBO_V2_BOOK_V1 — Combo Lab v2 survivor on the book exit (k=1). See spec.json."""
import os, sys, json, hashlib, warnings; warnings.filterwarnings("ignore")
import numpy as np, pandas as pd
from numba import njit
H = os.path.dirname(os.path.abspath(__file__)); R = "/Users/sachoki/Desktop/sachoki-desktop"; sys.path.insert(0, f"{R}/backend")
SEAL = hashlib.sha256(open(f"{H}/spec.json", "rb").read()).hexdigest()[:16]; assert SEAL == sys.argv[1], SEAL
import duckdb
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U
from qlib_lab.combo_lab.search_v2 import russell_recon_days
S_ = 0.0015; rng = np.random.default_rng(20261023); LAST = "2026-07-20"


@njit(cache=False)
def trail_ret(o, h, l, c, atrp, b, jend):
    e = o[b + 1] * (1 + S_)
    if not (e > 0): return np.nan
    tr = atrp[b] * 12.0
    if not (tr == tr): return np.nan
    tr = min(max(tr, 0.15), 0.60); pk = e; hd = e * 0.85; end = min(b + 61, jend)
    for q in range(b + 1, end):
        if q > b + 1 and o[q] <= hd: return o[q] / e - 1 - S_
        if l[q] <= hd: return -0.15 - S_
        pk = max(pk, h[q]); ts = pk * (1 - tr)
        if q > b + 1 and o[q] <= ts: return o[q] / e - 1 - S_
        if l[q] <= ts: return ts / e - 1 - S_
    return c[end - 1] / e - 1 - S_


a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
B = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, atr_14 atr, avg_vol_20d av,
        coalesce(rtb_phase='D', false) pd_, coalesce(sig_blue=1 AND sig_cci0r=1 AND rtb_phase='D', false) cmb
    FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf(); a.close()
n = len(B); tk = B.ticker.to_numpy(); D = B.d.to_numpy()
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]; ends_of = np.repeat(ends, ends - starts)
o, h, l, c, atr = (B[x].to_numpy(float) for x in ("o", "h", "l", "c", "atr")); atrp = atr / c
recon = np.isin(D, [str(x) for x in russell_recon_days()])
ok = (c >= 5) & np.isfinite(atrp) & (D >= "2021-10-01") & (D <= LAST) & (np.arange(n) + 61 < ends_of) & ~recon
liq = ok & (c >= 8) & (c * B.av.to_numpy(float) >= 3e6)
band = np.where(c >= 89, 2, np.where(c >= 21, 1, 0))
ctrl = np.concatenate([np.arange(s + rng.integers(40), e, 40) for s, e in zip(starts, ends)]); ctrl = ctrl[liq[ctrl]]
qs = np.quantile(atrp[ctrl], [0.2, 0.4, 0.6, 0.8]); aq = lambda ix: np.searchsorted(qs, atrp[ix])
C = pd.DataFrame({"d": D[ctrl], "b": band[ctrl], "q": aq(ctrl), "r": np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ctrl]) * 100}).dropna()
cm = C.groupby(["d", "b", "q"]).r.mean()


def outcome(mask):
    ii = np.flatnonzero(mask & ok)
    F = pd.DataFrame({"i": ii, "d": D[ii], "px": c[ii]})
    F["ret"] = np.array([trail_ret(o, h, l, c, atrp, int(i), int(ends_of[i])) for i in ii]) * 100
    F["adj"] = F.ret - cm.reindex(pd.MultiIndex.from_arrays([D[ii], band[ii], aq(ii)])).to_numpy()
    return F[F.adj.notna()].reset_index(drop=True)


def ci_mean(x, d, nb=2000):
    days, ix = np.unique(d, return_inverse=True); s = np.bincount(ix, x); w = np.bincount(ix)
    I = rng.integers(0, len(days), (nb, len(days))); return [round(float(x.mean()), 2), *np.round(np.percentile(s[I].sum(1) / w[I].sum(1), [2.5, 97.5]), 2)]


base = outcome(B.pd_.to_numpy()); comb = outcome(B.cmb.to_numpy())
x, d = comb.adj.to_numpy(), comb.d.to_numpy()
full = ci_mean(x, d); mine = comb[comb.d <= "2023-12-31"]; ver = comb[comb.d >= "2024-01-01"]
byday = comb.groupby("d").adj.sum().sort_values(ascending=False); top2 = float(byday.head(2).sum() / byday.sum()) if byday.sum() > 0 else float("inf")
pl = np.array([base.adj.to_numpy()[rng.choice(len(base), len(comb), replace=False)].mean() for _ in range(500)]); pct = float((pl < x.mean()).mean())
r = dict(n=len(comb), days=int(comb.d.nunique()), raw_median=round(float(comb.ret.median()), 2), raw_mean=round(float(comb.ret.mean()), 2),
         win=round(float((comb.ret > 0).mean()), 3), adj_mean_ci=full, base_phaseD_adj=round(float(base.adj.mean()), 2), base_n=len(base),
         mine=ci_mean(mine.adj.to_numpy(), mine.d.to_numpy()) + [len(mine)], verify=ci_mean(ver.adj.to_numpy(), ver.d.to_numpy()) + [len(ver)],
         top2_day_share=round(top2, 3), placebo_pct=round(pct, 3), placebo_mean=round(float(pl.mean()), 2),
         per_year={y: f"{g.adj.mean():+.2f} (n {len(g)})" for y, g in comb.groupby(comb.d.str[:4])},
         per_band={lab: f"{g.adj.mean():+.2f} (n {len(g)})" for lab, g in comb.groupby(pd.cut(comb.px, [5, 21, 89, 1e9], right=False, labels=["$5-21", "$21-89", "$89+"]))})
checks = dict(ci_low_pos=full[1] > 0, verify_pos=r["verify"][0] > 0, mine_pos=r["mine"][0] > 0, top2_ok=top2 < 0.25, placebo_ok=pct >= 0.95)
r["checks"] = checks; r["verdict"] = "PASS" if all(checks.values()) else "FAIL"
for k_, v_ in r.items(): print(f"  {k_:16s} {v_}")
json.dump(dict(seal=SEAL, results=r), open(f"{H}/RESULT.json", "w"), indent=1, default=str)
