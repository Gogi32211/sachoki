"""L8.2 — continuation or reversal: a PROPERTY of price motion, not a signal (user 2026-11-05, the L8 motion lab).

For every day, across all eligible stocks (Book21 universe):
  past move   r_L = close_t / close_{t−L} − 1, L ∈ {5, 20, 60}        (known at the close of t)
  future      A_H = cell-excess outcome of a next-open entry, H ∈ {h5, h10, h20, book60} (lake outcomes, matured only)
  IC          Spearman rank correlation of r_L and A_H within the day (+ = the move continues, − = it reverts)
  spread      mean A_H of the top past-move quintile − bottom quintile, in pp (the same thing in money units)
Segments: all · price band (3) · ATR quintile (5) · RS intact / broken — ranks within (day, segment). SPY regime splits DAYS.
Per (L, H, segment): mean IC and spread 2004-22 with a Newey-West t (lag = horizon, overlapping outcomes), the 2004-08 sign and
the 7 two-year validate folds 2009-22 (replicated = same sign in 2004-08 and ≥ 5/7), every year 2004-26 (2023-26 shown, marked),
and by SPY state. Output lake/motion/persist_daily.parquet + persist.json."""
import os, sys, json, time
import numpy as np, pandas as pd
from . import paths

OUT = os.path.join(paths.LAKE, "motion"); LS = (5, 20, 60); HS = ("h5", "h10", "h20", "book60"); HL = {"h5": 5, "h10": 10, "h20": 20, "book60": 60}
SPY = {0: "SPY↑ მშვიდი", 1: "SPY↑ ვოლატილური", 2: "SPY↓ მშვიდი", 3: "SPY↓ ვოლატილური"}


def _nw_t(x, lag):
    x = np.asarray(x, float); x = x[np.isfinite(x)]; n = len(x)
    if n < 30:
        return np.nan
    u = x - x.mean(); s = (u * u).mean()
    for k in range(1, lag + 1):
        s += 2 * (1 - k / (lag + 1)) * (u[k:] * u[:-k]).mean()
    return float(x.mean() / np.sqrt(s / n))


def _grank(key, v):
    """percentile rank of v within each group key (average ties not needed: continuous values), numpy lexsort."""
    o = np.lexsort((v, key)); k = key[o]
    start = np.r_[0, np.flatnonzero(np.diff(k)) + 1]; cnt = np.diff(np.r_[start, len(k)])
    pos = np.arange(len(k)) - np.repeat(start, cnt); r = np.empty(len(k)); r[o] = (pos + 1) / np.repeat(cnt, cnt)
    return r


def build(log=print):
    from .engine import Store
    t0 = time.time(); st = Store.get(); N = st.N; days = st.days; D = len(days)
    day = np.asarray(st.day).astype(np.int64); tid = np.asarray(st.tid)
    c = pd.read_parquet(paths.BARS, columns=["close"]).close.to_numpy(float)
    first = np.r_[True, tid[1:] != tid[:-1]]; age = np.arange(N) - np.maximum.accumulate(np.where(first, np.arange(N), 0))
    past = {}
    for L in LS:
        p = np.full(N, np.nan); p[L:] = c[L:] / c[:-L] - 1; p[age < L] = np.nan; past[L] = p
    elig = np.asarray(st.elig)
    seg = {"all": np.zeros(N, np.int8), "band": np.asarray(st.dense_arr("C:band")).astype(np.int8),
           "atrq": np.asarray(st.dense_arr("C:atrq")).astype(np.int8), "rs": np.asarray(st.dense_arr("C:rs")).astype(np.int8)}
    spy_day = pd.Series(np.asarray(st.dense_arr("C:spy"))).groupby(day).first().reindex(range(D)).fillna(-1).astype(int).to_numpy()
    yr = np.array([int(d[:4]) for d in days])
    rows = []
    for H in HS:
        A = np.asarray(st.Akind[H], np.float64); M = np.asarray(st.Mkind[H])
        okH = elig & np.isfinite(A) & (M >= 0) & (M <= D - 1)
        for L in LS:
            ok = okH & np.isfinite(past[L]); idx = np.flatnonzero(ok)
            dd, xx, yy = day[idx], past[L][idx], A[idx]
            for fam, sv in seg.items():
                s_ = sv[idx]; keep = s_ >= 0
                key = dd[keep] * 8 + s_[keep].astype(np.int64); K = D * 8; fy = yy[keep]
                xr = _grank(key, xx[keep]); yr_ = _grank(key, fy)
                f = pd.DataFrame({"s": s_[keep]})
                n = np.bincount(key, minlength=K).astype(float)
                sx, sy = np.bincount(key, xr, K), np.bincount(key, yr_, K)
                sxy, sxx, syy = np.bincount(key, xr * yr_, K), np.bincount(key, xr * xr, K), np.bincount(key, yr_ * yr_, K)
                cov = sxy / np.maximum(n, 1) - (sx / np.maximum(n, 1)) * (sy / np.maximum(n, 1))
                vx = sxx / np.maximum(n, 1) - (sx / np.maximum(n, 1)) ** 2; vy = syy / np.maximum(n, 1) - (sy / np.maximum(n, 1)) ** 2
                ic = np.where((n >= 30) & (vx > 0) & (vy > 0), cov / np.sqrt(np.maximum(vx * vy, 1e-12)), np.nan)
                q5, q1 = xr > 0.8, xr <= 0.2
                n5, n1 = np.bincount(key[q5], minlength=K), np.bincount(key[q1], minlength=K)
                s5, s1 = np.bincount(key[q5], fy[q5], K), np.bincount(key[q1], fy[q1], K)
                spr = np.where((n5 >= 5) & (n1 >= 5), s5 / np.maximum(n5, 1) - s1 / np.maximum(n1, 1), np.nan)
                ic, spr, n = ic.reshape(D, 8), spr.reshape(D, 8), n.reshape(D, 8)
                for sv_ in np.unique(f.s.to_numpy()):
                    rows.append(pd.DataFrame({"d": np.arange(D), "L": L, "H": H, "fam": fam, "seg": int(sv_), "ic": ic[:, sv_], "spread": spr[:, sv_], "n": n[:, sv_]}))
            log(f"L8.2 L{L} {H}", f"[{time.time()-t0:.0f}s]")
    R = pd.concat(rows, ignore_index=True); R = R[R.n >= 30]
    os.makedirs(OUT, exist_ok=True); R.to_parquet(os.path.join(OUT, "persist_daily.parquet"), index=False)
    # summary
    v0 = np.searchsorted(days, "2009-01-01"); hold = np.searchsorted(days, "2023-01-01")
    folds = [(np.searchsorted(days, f"{2009 + 2 * k}-01-01"), np.searchsorted(days, f"{2011 + 2 * k}-01-01")) for k in range(7)]
    S = []
    for (L, H, fam, sg), g in R.groupby(["L", "H", "fam", "seg"]):
        d = g.d.to_numpy(); ic = g.ic.to_numpy(); sp = g.spread.to_numpy(); m22 = d < hold
        disc = d < v0 - HL[H]; mean = float(np.nanmean(ic[m22]))
        fold = [float(np.nanmean(ic[(d >= a) & (d < b - HL[H])])) for a, b in folds]
        agree = sum(1 for x in fold if np.isfinite(x) and np.sign(x) == np.sign(mean))
        d0 = float(np.nanmean(ic[disc]))
        years = {int(y): round(float(np.nanmean(ic[yr[d] == y])), 4) for y in np.unique(yr[d])}
        yrs_sp = {int(y): round(float(np.nanmean(sp[yr[d] == y])), 3) for y in np.unique(yr[d])}
        spyd = spy_day[d]
        S.append({"L": int(L), "H": H, "fam": fam, "seg": int(sg), "ic": round(mean, 4), "t_nw": round(_nw_t(ic[m22], HL[H]), 2),
                  "spread": round(float(np.nanmean(sp[m22])), 3), "ic_2004_08": round(d0, 4), "folds": [round(x, 4) for x in fold], "agree": agree,
                  "replicated": bool(np.sign(d0) == np.sign(mean) and agree >= 5 and abs(_nw_t(ic[m22], HL[H])) >= 3),
                  "ic_2023_26": round(float(np.nanmean(ic[~m22])), 4) if (~m22).any() else None, "ic_last12m": round(float(np.nanmean(ic[d >= D - 252])), 4),
                  "years": years, "years_spread": yrs_sp,
                  "by_spy": {SPY[s]: round(float(np.nanmean(ic[m22 & (spyd == s)])), 4) for s in SPY if (m22 & (spyd == s)).sum() > 50}})
    out = {"built": time.strftime("%FT%T"), "rows": S,
           "note": "IC + = continuation, − = reversal; replicated = same sign 2004-08 and ≥ 5/7 validate folds 2009-22 and |NW t| ≥ 3; 2023-26 shown apart (HOLDOUT, descriptive)"}
    json.dump(out, open(os.path.join(OUT, "persist.json"), "w"), ensure_ascii=False)
    log("L8.2 done", len(S), "cells", f"[{time.time()-t0:.0f}s]")


def read():
    p = os.path.join(OUT, "persist.json")
    return json.load(open(p)) if os.path.exists(p) else {"rows": []}


if __name__ == "__main__":
    from analytics.weekly import due
    a = sys.argv[1:]
    if a and a[0] == "--weekly" and not due():
        print("L8.2: weekly — skipped"); sys.exit(0)
    build(); sys.exit(0)
