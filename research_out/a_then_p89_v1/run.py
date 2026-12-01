"""A_THEN_P89_V1 — DESCRIPTIVE (no verdict). User 2026-12-01 from AMD 2026-03-30/31 (A 25/22) → P89 04-01/02.
Event = P89 bar t (open < EMA89 < close) with max A over t-K..t-1 >= THR. Entry next open. 2018-01 … 2026-11 (A exists from 2018).
Controls: C1 = P89 without A>=THR in the K bars before; C2 = bar with A>=THR in t-K..t-1 but NO P89 on t. All cell-matched
(same day × price band × ATR quintile via M2 day-demeaning + band/atrq cells). A points were built on 2004-21 years and validated on
2022-26 and the user picked the pattern on AMD 2026 → nothing here is out-of-sample; a verdict would need a FORWARD seal."""
import os, sys, json, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, os.path.join(os.path.dirname(RO), "backend"))
from book2 import Book21, block_bound
from analytics import paths
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2018-01-02", last="2026-11-27"); n = bk.n; D = bk.D; tk = bk.tk; o, c, h_, l_ = bk.o, bk.c, bk.h, bk.l
M2 = bk.market_excess(); R2 = bk.R2; sym = bk.B["sym"].to_numpy()
log("frame", n, "ok", int(bk.ok.sum()))
rs = pd.read_parquet(paths.LAKE + "/row_score.parquet", columns=["sym", "d", "A"])
fi = bk.rows_of("sym", rs.sym.to_numpy(), rs.d.astype(str).to_numpy()); A = np.full(n, np.nan); k = fi >= 0; A[fi[k]] = rs.A.to_numpy()[k]
z = pd.read_parquet("/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross/daily.parquet", columns=["sym", "d", "p89"],
                    filters=[("d", ">=", "2017-12-01")])
fz = bk.rows_of("sym", z.sym.astype(str).to_numpy(), z.d.astype(str).str[:10].to_numpy()); P89 = np.zeros(n, bool); kz = fz >= 0; P89[fz[kz]] = z.p89.to_numpy()[kz]
log("A joined", float(np.isfinite(A).mean()), "P89 joined", int(P89.sum()))
def same(k): return np.r_[np.zeros(k, bool), tk[k:] == tk[:-k]]
def lag(x, k):
    y = np.r_[np.full(k, np.nan), x[:-k]].astype(float); y[~same(k)] = np.nan; return y
def fwd_ret(hz):  # entry open t+1 → close t+hz, same chain
    i = np.arange(n); j = i + hz; e = i + 1; okk = (j < n)
    okk[okk] &= (tk[np.minimum(j, n - 1)][okk] == tk[okk])
    r = np.full(n, np.nan); r[okk] = (c[j[okk]] / o[e[okk]] - 1) * 100; return r
RET = {f"h{hz}": fwd_ret(hz) for hz in (5, 10, 20)}
def demean(x, mask):
    s = pd.Series(np.where(mask, x, np.nan)); m = s.groupby(D).transform("mean").to_numpy(); return x - m
EL = bk.ok & np.isfinite(M2) & np.isfinite(A)
EX = {kk: demean(v, EL & np.isfinite(v)) for kk, v in RET.items()}
av = bk.B["avg_vol_20d"].to_numpy(float); dv = c * av
rk = pd.Series(dv).where(EL).groupby(D).rank(ascending=False, method="first").to_numpy(); L500 = EL & (rk <= 500)
band = np.asarray(bk.band); idx = np.arange(n); aq = np.asarray(bk.aq(idx)); cell = band * 10 + aq
def cellmatch(x, arm, base):
    """arm residual vs base mean in the same band×atrq cell (x already day-demeaned)."""
    b = base & np.isfinite(x); cm = pd.Series(x[b]).groupby(cell[b]).mean()
    a = np.flatnonzero(arm & np.isfinite(x)); mu = cm.reindex(cell[a]).to_numpy(); kk = np.isfinite(mu)
    return x[a][kk] - mu[kk], a[kk]
def stats(arm, U, base):
    out = {"n": int((arm & U).sum()), "days": int(len(np.unique(D[arm & U]))), "tickers": int(len(np.unique(tk[arm & U])))}
    a = np.flatnonzero(arm & U)
    for kk, r in RET.items():
        rr = r[a]; rr = rr[np.isfinite(rr)]
        out[kk] = {"mean": round(float(rr.mean()), 2), "median": round(float(np.median(rr)), 2), "up%": round(float((rr > 0).mean() * 100), 1),
                   "excess_vs_base": round(float(cellmatch(EX[kk], arm & U, base & U)[0].mean()), 2)}
    x, ai = cellmatch(M2, arm & U, base & U)
    out["book_M2_vs_base"] = round(float(x.mean()), 2); out["book_M2_bound95"] = round(block_bound(x, D[ai], 0.05), 2)
    out["book_raw"] = {"mean": round(float(np.nanmean(R2[a])), 2), "median": round(float(np.nanmedian(R2[a])), 2), "win%": round(float((R2[a] > 0).mean() * 100), 1)}
    yy = pd.Series(x).groupby(pd.Series(D[ai]).str[:4].to_numpy()).mean(); out["years_M2"] = {k_: round(float(v), 2) for k_, v in yy.items()}
    out["years_pos"] = f"{int((yy > 0).sum())}/{len(yy)}"
    out["bands_M2"] = {bl: round(float(x[band[ai] == bi].mean()), 2) if (band[ai] == bi).sum() >= 30 else None for bi, bl in ((0, "<$21"), (1, "$21-89"), (2, ">=$89"))}
    return out
res = {"name": "A_THEN_P89_V1", "status": "DESCRIPTIVE — not a verdict", "window": ["2018-01-02", "2026-11-27"], "grid": {}}
for K in (3, 5, 10):
    amax = np.fmax.reduce([lag(A, k_) for k_ in range(1, K + 1)])
    for THR in (20, 25, 30):
        hiA = amax >= THR
        for U_name, U in (("liquid500", L500), ("all", EL)):
            key = f"K{K}_A{THR}_{U_name}"
            E = P89 & hiA
            row = {"EVENT A≥thr→P89": stats(E, U, EL & ~E)}
            if K == 5 and THR == 20:
                row["C1 P89 without high A (vs all)"] = stats(P89 & ~hiA, U, EL & ~(P89 & ~hiA))
                row["C2 high A, no P89 (vs all)"] = stats(hiA & ~P89, U, EL & ~(hiA & ~P89))
                row["EVENT vs C1 (P89 without A)"] = stats(E, U, P89 & ~hiA)
                row["EVENT vs C2 (high A without P89)"] = stats(E, U, hiA & ~P89)
            res["grid"][key] = row
            ev = row["EVENT A≥thr→P89"]; log(key, "n", ev["n"], "h20", ev["h20"], "book M2", ev["book_M2_vs_base"], "yrs", ev["years_pos"])
# the user's own case
am = (sym == "AMD") & (D >= "2026-02-01") & (D <= "2026-04-30") & P89
res["AMD_P89_2026"] = [{"d": D[i], "A_max_prev5": float(np.nanmax([A[i - k_] for k_ in range(1, 6)])), "h20": round(float(RET["h20"][i]), 1),
                        "book_raw": round(float(R2[i]), 1) if np.isfinite(R2[i]) else None} for i in np.flatnonzero(am)]
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False); log("wrote")
