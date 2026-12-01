"""A_VS_BC_V1 — DESCRIPTIVE. User 2026-12-01: bars where A = B + C, A > B + C, A < B + C — any regularity?
A, B, C = the same 94 rows scored with three yardsticks (A raw close t+20 · B −8 % stop 20 bars · C +10/−7 % 20 bars), corr ≈ 0.89.
D = A − (B + C). Win/loss at h5/h10/h20 (entry next open, exit close t+h), raw and vs the same-day market. Because D moves with A,
every contrast is also shown MATCHED on the exact A value (× price band × ATR quintile): does D say anything beyond A itself?
Liquid-500 point-in-time + full scored universe, 2018-01 … 2026-11. Not out-of-sample (A/B/C points built on 2004-21, validated 2022-26)."""
import os, sys, json, time
import numpy as np, pandas as pd
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, os.path.join(os.path.dirname(RO), "backend"))
from book2 import Book21, block_bound
from analytics import paths
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
bk = Book21(first="2018-01-02", last="2026-11-27"); n = bk.n; D = bk.D; tk = bk.tk; o, c = bk.o, bk.c
M2 = bk.market_excess()
rs = pd.read_parquet(paths.LAKE + "/row_score.parquet", columns=["sym", "d", "A", "B", "C"])
fi = bk.rows_of("sym", rs.sym.to_numpy(), rs.d.astype(str).to_numpy()); k = fi >= 0
A = np.full(n, np.nan); B = np.full(n, np.nan); C = np.full(n, np.nan)
A[fi[k]] = rs.A.to_numpy()[k]; B[fi[k]] = rs.B.to_numpy()[k]; C[fi[k]] = rs.C.to_numpy()[k]
DD = A - (B + C)
def fwd_ret(hz):
    i = np.arange(n); j = i + hz; okk = j < n; okk[okk] &= tk[np.minimum(j, n - 1)][okk] == tk[okk]
    r = np.full(n, np.nan); r[okk] = (c[j[okk]] / o[np.minimum(i + 1, n - 1)][okk] - 1) * 100; return r
RET = {f"h{h}": fwd_ret(h) for h in (5, 10, 20)}
EL = bk.ok & np.isfinite(M2) & np.isfinite(A)
EX = {}
for kk, v in RET.items():
    s = pd.Series(np.where(EL & np.isfinite(v), v, np.nan)); EX[kk] = v - s.groupby(D).transform("mean").to_numpy()
av = bk.B["avg_vol_20d"].to_numpy(float); dv = c * av
rk = pd.Series(dv).where(EL).groupby(D).rank(ascending=False, method="first").to_numpy(); L500 = EL & (rk <= 500)
band = np.asarray(bk.band); aq = np.asarray(bk.aq(np.arange(n)))
Ai = np.where(np.isfinite(A), np.clip(A, -5, 60), -99).astype(int); cell = Ai * 100 + band * 10 + aq
log("eligible", int(EL.sum()), "L500", int(L500.sum()), "D=0/>0/<0", [round(float(x), 3) for x in ((DD[EL] == 0).mean(), (DD[EL] > 0).mean(), (DD[EL] < 0).mean())])
GROUPS = {"A = B+C": DD == 0, "A > B+C": DD > 0, "A < B+C": DD < 0}
def wl(m, U):
    a = np.flatnonzero(m & U); out = {"n": int(len(a)), "A_mean": round(float(np.nanmean(A[a])), 1)}
    for kk in ("h5", "h10", "h20"):
        r = RET[kk][a]; x = EX[kk][a]; f = np.isfinite(r) & np.isfinite(x); r, x = r[f], x[f]; w, l = r[r > 0], r[r <= 0]
        rest = U & ~m & np.isfinite(EX[kk]); cm = pd.Series(EX[kk][rest]).groupby(cell[rest]).mean()
        mu = cm.reindex(cell[a][f]).to_numpy(); g = np.isfinite(mu)
        out[kk] = {"win%": round(float((r > 0).mean() * 100), 1), "beat_mkt%": round(float((x > 0).mean() * 100), 1),
                   "PF": round(float(w.sum() / -l.sum()), 2), "mean": round(float(r.mean()), 2), "median": round(float(np.median(r)), 2),
                   "vs_mkt": round(float(x.mean()), 2), "vs_same_A": round(float((x[g] - mu[g]).mean()), 2)}
        if kk == "h20":
            res_ = x[g] - mu[g]; dd = D[a][f][g]
            out["h20_vs_same_A_bound95"] = round(block_bound(res_, dd, 0.05, side=+1 if res_.mean() > 0 else -1), 2)
            yy = pd.Series(res_).groupby(dd.astype("U4")).mean(); out["h20_vs_same_A_years"] = {k_: round(float(v), 2) for k_, v in yy.items()}
            out["h20_win%_years"] = {k_: round(float(v) * 100, 1) for k_, v in pd.Series(r > 0).groupby(D[a][f].astype("U4")).mean().items()}
    return out
res = {"name": "A_VS_BC_V1", "status": "DESCRIPTIVE", "groups": {}, "by_A_band": {}, "by_D_size": {}}
for U_name, U in (("liquid500", L500), ("all", EL)):
    res["groups"][U_name] = {g: wl(m, U) for g, m in GROUPS.items()}
    for g, v in res["groups"][U_name].items(): log(U_name, g, v["n"], "A", v["A_mean"], "h20", v["h20"])
    # same thing inside A bands (low / mid / high A)
    for lo, hi in ((-99, 4), (5, 14), (15, 24), (25, 99)):
        Ab = (A >= lo) & (A <= hi)
        res["by_A_band"][f"{U_name} A {lo}..{hi}"] = {g: {kk: v[kk] for kk in ("n", "h20")} for g, v in ((g, wl(m & Ab, U)) for g, m in GROUPS.items())}
    # dose: size of D
    for nm, m in (("D <= -5", DD <= -5), ("D -4..-1", (DD >= -4) & (DD <= -1)), ("D 0", DD == 0), ("D 1..4", (DD >= 1) & (DD <= 4)),
                  ("D 5..9", (DD >= 5) & (DD <= 9)), ("D >= 10", DD >= 10)):
        v = wl(m, U); res["by_D_size"][f"{U_name} {nm}"] = {kk: v[kk] for kk in ("n", "A_mean", "h5", "h20")}
json.dump(res, open(f"{H}/RESULT.json", "w"), indent=1, ensure_ascii=False); log("wrote")
