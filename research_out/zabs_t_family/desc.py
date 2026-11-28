"""ZABS_T_FAMILY_DESC — descriptive, not sealed. User 2026-11-28: "ki, aawyve Z-shtantqma → T ojaxi da shevamowmot".
The family is grouped by MEANING, fixed before any outcome is seen (no sequence is selected by its past return):
  ZA = Z-absorption codes {Z1, Z1G, Z2, Z2G, Z5, Z10, Z11} (as research_out/mtf_nest_acc); a bar t is a T bar when t_sig is set.
  F0  = T on bar t, bar t−1 is a ZA bar, and ≥ 2 ZA bars among t−5..t−1   (sellers absorbed for days, then the first buyer bar)
  F1  = F0 and the ZA bars sit at the low: ≥ 2 ZA bars in t−5..t−1 with low ≤ 1.03 × the 10-bar low (t−10..t−1)   ← MAIN
  F2  = F1 inside an ACC zone (25-bar range ≤ 35 % and ≥ 2 ZA lows near the 25-bar low)  vs  ACC days without F1
  F3  = F1 with ≥ 3 ZA bars at the low
  Controls: every T bar; T bars without any ZA in t−5..t−1; ACC days without F1.
  T code (T1 … T12, T1G, T2G) and RSI band are REPORTED for F1, never used to pick a winner.
Liquid-500 point-in-time; M20 = h20 − same-day L500 mean (entry next open); day-mean with 95 % day bootstrap; windows
2004-12 / 2013-21 / 2022-26; years positive; price bands; median; top-10 tickers removed; A2 (ATR-matched) beside it."""
import os, sys, json, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, duckdb
import logging; logging.disable(logging.WARNING)
from book2 import Book21
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; D = bk.D; tk = bk.tk; Bf = bk.B
o, h, l, c = (x.astype(float) for x in (bk.o, bk.h, bk.l, bk.c))
ent = o[np.minimum(np.arange(n) + 1, n - 1)]
idx = np.arange(n); j_ = idx + 20; g_ = j_ < bk.ends_of; H20 = np.full(n, np.nan); H20[g_] = (c[j_[g_]] / ent[g_] - 1) * 100
dv = c * Bf.avg_vol_20d.to_numpy(float)
L500 = bk.ok & (pd.Series(dv).where(bk.ok).groupby(D).rank(ascending=False, method="first").to_numpy() <= 500)
k_ = L500 & np.isfinite(H20); M20 = H20 - pd.Series(H20[k_]).groupby(D[k_]).mean().reindex(D).to_numpy()
import studio.paths as P
con = duckdb.connect(); con.execute("SET memory_limit='5GB'")
tcode = np.full(n, "", dtype=object); zcode = np.full(n, "", dtype=object)
for src, how, w in (("'/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb'", "series", "date >= '2003-11-01' and date <= '2021-12-31'"),
                    (f"'{P.ANALYTICS_DB}'", "sym", "date >= '2022-01-01'")):
    con.execute(f"ATTACH {src} AS x (READ_ONLY)")
    X = con.execute(f"select ticker, cast(date as varchar) d, any_value(coalesce(t_sig,'')) t, any_value(coalesce(z_sig,'')) z from x.bars where {w} group by 1,2").fetchdf()
    con.execute("DETACH x")
    r = bk.rows_of(how, X.ticker.to_numpy(), X.d.to_numpy()); m = r >= 0
    tcode[r[m]] = X.t.to_numpy()[m]; zcode[r[m]] = X.z.to_numpy()[m]; log(how, len(X), "match", round(m.mean(), 3))
isT = tcode != ""; za = np.isin(zcode, ["Z1", "Z1G", "Z2", "Z2G", "Z5", "Z10", "Z11"])
def lagged(arr, k):
    j = idx - k; ok = j >= 0; ok[ok] &= tk[j[ok]] == tk[ok]; return ok, np.where(ok, j, 0)
lo10 = np.full(n, np.inf)
for k in range(1, 11):
    ok, jj = lagged(None, k); lo10 = np.where(ok, np.minimum(lo10, l[jj]), lo10)
zn = np.zeros(n, np.int16); zlow = np.zeros(n, np.int16)
for k in range(1, 6):
    ok, jj = lagged(None, k); a = ok & za[jj]; zn += a; zlow += a & (l[jj] <= 1.03 * lo10)
ok1, j1 = lagged(None, 1); prevZA = ok1 & za[j1]
hi25 = pd.Series(h).groupby(tk).rolling(25, min_periods=25).max().reset_index(level=0, drop=True).sort_index().to_numpy()
lo25 = pd.Series(l).groupby(tk).rolling(25, min_periods=25).min().reset_index(level=0, drop=True).sort_index().to_numpy()
cnt = np.zeros(n, np.int16)
for k in range(25):
    ok, jj = lagged(None, k); cnt += ok & za[jj] & (l[jj] <= 1.06 * lo25)
ACC = (hi25 / lo25 - 1 <= 0.35) & (cnt >= 2)
dc = np.r_[np.nan, np.diff(c)]; dc[np.r_[True, tk[1:] != tk[:-1]]] = np.nan
ew = lambda s: s.groupby(tk).transform(lambda x: x.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean())
RSI = (100 - 100 / (1 + ew(pd.Series(np.clip(dc, 0, None))) / ew(pd.Series(np.clip(-dc, 0, None))))).to_numpy()
F0 = isT & prevZA & (zn >= 2); F1 = isT & prevZA & (zlow >= 2); F3 = isT & prevZA & (zlow >= 3)
log("L500 shares: T", round(float(isT[L500].mean()), 3), "F0", round(float(F0[L500].mean()), 4), "F1", round(float(F1[L500].mean()), 4), "F3", round(float(F3[L500].mean()), 4))
yr = D.astype("U4").astype(int)
WIN = {"04-12": (2004, 2012), "13-21": (2013, 2021), "22-26": (2022, 2026)}
def stats(m):
    out = {}
    for w, (a, b) in WIN.items():
        r = np.flatnonzero(m & L500 & np.isfinite(M20) & (yr >= a) & (yr <= b))
        if len(r) < 40: out[w] = {"n": int(len(r))}; continue
        d = pd.Series(M20[r]).groupby(D[r]).mean(); yy = pd.Series(M20[r]).groupby(yr[r]).mean()
        rng = np.random.default_rng(20261124); bs = [rng.choice(d.values, len(d)).mean() for _ in range(400)]
        top = pd.Series(M20[r], index=tk[r]).groupby(level=0).sum().sort_values(ascending=False)
        bands = {bn: round(float(M20[r][(c[r] >= lo) & (c[r] < hi_)].mean()), 2) if ((c[r] >= lo) & (c[r] < hi_)).sum() >= 30 else None
                 for bn, lo, hi_ in (("<21", 0, 21), ("21-89", 21, 89), (">=89", 89, 1e12))}
        out[w] = {"n": int(len(r)), "days": int(len(d)), "tk": int(len(np.unique(tk[r]))), "dm": round(float(d.mean()), 2),
                  "ci": [round(float(np.percentile(bs, 2.5)), 2), round(float(np.percentile(bs, 97.5)), 2)],
                  "med": round(float(np.median(M20[r])), 2), "t10": round(float(M20[r][~np.isin(tk[r], top.index[:10])].mean()), 2),
                  "A2": round(float(np.nanmean(bk.A2[r])), 2), "yrs": f"{int((yy > 0).sum())}/{len(yy)}", "bands": bands}
    return out
arms = {"all L500": np.ones(n, bool), "every T": isT, "T without ZA in 5 before": isT & (zn == 0),
        "F0 ZA→T (≥2 ZA in 5, t−1 ZA)": F0, "F1 ZA-at-low→T (MAIN)": F1, "F3 ≥3 ZA-at-low→T": F3,
        "ACC zone without F1": ACC & ~F1, "F2 F1 ∧ ACC": F1 & ACC, "F1 ∧ ¬ACC": F1 & ~ACC,
        "F1 ∧ RSI<35": F1 & (RSI < 35), "F1 ∧ RSI 35-50": F1 & (RSI >= 35) & (RSI < 50), "F1 ∧ RSI≥50": F1 & (RSI >= 50)}
for tc in ["T1", "T1G", "T2", "T2G", "T3", "T4", "T5", "T6", "T9", "T10", "T11", "T12"]:
    arms[f"F1 · {tc}"] = F1 & (tcode == tc)
res = {k: stats(m) for k, m in arms.items()}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False)
for k, s in res.items():
    for w in WIN:
        x = s[w]
        if "dm" in x: print(f"{k:32s} {w} n={x['n']:7d} d={x['days']:4d} tk={x['tk']:4d} | dm {x['dm']:+.2f} {x['ci']} med {x['med']:+.2f} t10 {x['t10']:+.2f} A2 {x['A2']:+.2f} yrs {x['yrs']} | {x['bands']}")
        else: print(f"{k:32s} {w} n={x['n']}")
log("end")
