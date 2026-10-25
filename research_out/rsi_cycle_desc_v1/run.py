"""RSI_CYCLE_DESC_V1 — DESCRIPTIVE map of the user's RSI cycle (2026-10-25: "oversoldidan amosvla rsi50-mde, mere xSirad
modis qvemot da Semdegi testi rsi50 zonis … rsi50 + zeda diapazoni … tu Senarchunda breiqauti"). No mining, no selection,
no edge claim — frequencies and path facts only, per window, to design the target of the next (sealed) study.

PHASE 1 (from oversold): start s = RSI14 crosses below 30; exit e = first bar RSI >= 30 (<= 30 bars).
  A: from e, RSI >= 50 first (touch f) vs RSI < 30 again (re-oversold) vs 40-bar timeout.
  P: after f, does RSI drop back below 50 within 20 bars (pullback p)?  H1 = max high f..p-1.
  R: from p, RSI >= 50 again (reclaim r) vs RSI < 30 (fail) vs 40-bar timeout; depth = min RSI p..r; higher-low = min low p..r > episode low.
  B: from r, close > H1 (breakout) vs RSI < 40 (fail) vs 20-bar timeout.
PHASE 2 (RSI 50 as support): start u = RSI14 crosses above 60; H = max high from u until RSI < 50 (test bar p, <= 40 bars).
  R: from p, RSI >= 50 again (hold) vs RSI < 40 (fail) vs 30-bar timeout; then B as above vs H.
Bars: canonical 1D, Book.liq at the start bar, starts 2021-10-04..2026-07-20 (60+ bars of future)."""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, os.path.join(RO, "udn_confirm_v1"))
import numpy as np, pandas as pd, duckdb
from numba import njit
from common import Book, window, MINE, VERIFY, log
from studio.paths import db_path; from studio.db import UNIVERSE_PRIORITY_SQL as U

Bk = Book(seed=1); n = Bk.n; tk = Bk.tk; D = Bk.D
a = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
rsi = a.execute(f"""SELECT rsi_14 FROM bars WHERE universe<>'index' AND date >= DATE '2021-06-01'
    QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U})=1 ORDER BY ticker, date""").fetchdf().rsi_14.to_numpy(float); a.close()
assert len(rsi) == n
same1 = np.r_[False, tk[1:] == tk[:-1]]
ok_start = Bk.liq & (D >= "2021-10-04") & (D <= "2026-07-20") & (np.arange(n) + 61 < Bk.ends_of)


@njit(cache=False)
def phase1(rsi, lo, hi, cl, starts, ends_of):
    out = np.full((len(starts), 16), np.nan)
    for q in range(len(starts)):
        s = starts[q]; end = ends_of[s]; e = -1; lowA = lo[s]
        for j in range(s, min(s + 31, end)):
            lowA = min(lowA, lo[j])
            if rsi[j] >= 30: e = j; break
        if e < 0: continue
        out[q, 0] = e - s
        A = -1; f = -1
        for j in range(e, min(e + 41, end)):
            if rsi[j] >= 50: A = 1; f = j; break
            if rsi[j] < 30: A = 0; break
        out[q, 1] = A
        if A != 1: continue
        out[q, 2] = f - e; out[q, 3] = cl[f] / cl[e] - 1
        p = -1; h1 = hi[f]
        for k in range(f + 1, min(f + 21, end)):
            if rsi[k] < 50: p = k; break
            h1 = max(h1, hi[k])
        out[q, 4] = 1.0 if p >= 0 else 0.0
        if p < 0: continue
        out[q, 5] = p - f
        R = -1; r = -1; mn = rsi[p]; ml = lo[p]
        for k in range(p, min(p + 41, end)):
            mn = min(mn, rsi[k]); ml = min(ml, lo[k])
            if rsi[k] >= 50: R = 1; r = k; break
            if rsi[k] < 30: R = 0; break
        out[q, 6] = R; out[q, 7] = mn; out[q, 8] = 1.0 if ml > lowA else 0.0; out[q, 9] = ml / h1 - 1
        if R != 1: continue
        out[q, 10] = r - p
        B = -1
        for k in range(r, min(r + 21, end)):
            if cl[k] > h1: B = 1; out[q, 12] = k - r; break
            if rsi[k] < 40: B = 0; break
        out[q, 11] = B
        if r + 20 < end: out[q, 13] = cl[r + 20] / cl[r] - 1
        if e + 60 < end: out[q, 14] = cl[e + 60] / cl[e] - 1
        out[q, 15] = cl[r] / cl[e] - 1
    return out


@njit(cache=False)
def phase2(rsi, lo, hi, cl, starts, ends_of):
    out = np.full((len(starts), 9), np.nan)
    for q in range(len(starts)):
        u = starts[q]; end = ends_of[u]; p = -1; h = hi[u]
        for j in range(u, min(u + 41, end)):
            if rsi[j] < 50: p = j; break
            h = max(h, hi[j])
        out[q, 0] = 1.0 if p >= 0 else 0.0
        if p < 0: continue
        out[q, 1] = p - u
        R = -1; r = -1; mn = rsi[p]
        for k in range(p, min(p + 31, end)):
            mn = min(mn, rsi[k])
            if rsi[k] >= 50: R = 1; r = k; break
            if rsi[k] < 40: R = 0; break
        out[q, 2] = R; out[q, 3] = mn
        if R != 1: continue
        out[q, 4] = r - p
        B = -1
        for k in range(r, min(r + 21, end)):
            if cl[k] > h: B = 1; out[q, 6] = k - r; break
            if rsi[k] < 40: B = 0; break
        out[q, 5] = B
        if r + 20 < end: out[q, 7] = cl[r + 20] / cl[r] - 1
        out[q, 8] = cl[r] / cl[p] - 1
    return out


prev = np.r_[np.nan, rsi[:-1]]
s1 = np.flatnonzero(ok_start & same1 & (rsi < 30) & (prev >= 30)).astype(np.int64)
s2 = np.flatnonzero(ok_start & same1 & (rsi >= 60) & (prev < 60)).astype(np.int64)
P1 = phase1(rsi, Bk.l, Bk.h, Bk.c, s1, Bk.ends_of); P2 = phase2(rsi, Bk.l, Bk.h, Bk.c, s2, Bk.ends_of)
log("phase1 starts", len(s1), "phase2 starts", len(s2))
pct = lambda m: round(100 * float(np.mean(m)), 1) if len(m) else None
med = lambda x: round(float(np.nanmedian(x)), 3) if np.isfinite(x).any() else None


def summ1(M):
    x = P1[M]; ex = x[np.isfinite(x[:, 1])]; A = ex[:, 1]
    t = ex[A == 1]; pb = t[t[:, 4] == 1]; R = pb[np.isfinite(pb[:, 6])]
    rc = R[R[:, 6] == 1]; B = rc[:, 11]
    return {"episodes": int(len(ex)),
            "A_reach50_%": pct(A == 1), "A_reoversold_%": pct(A == 0), "A_timeout_%": pct(A == -1),
            "A_bars_to_50_med": med(t[:, 2]), "A_price_oversold_exit_to_50_med_%": med(100 * t[:, 3]),
            "P_pullback_below50_within20_%": pct(t[:, 4] == 1), "P_bars_50_to_pullback_med": med(pb[:, 5]),
            "R_reclaim50_%": pct(R[:, 6] == 1), "R_fail_below30_%": pct(R[:, 6] == 0), "R_timeout_%": pct(R[:, 6] == -1),
            "R_depth_minRSI_med": med(R[:, 7]), "R_depth_min_rsi_ge40_%": pct(R[:, 7] >= 40),
            "R_higher_low_vs_oversold_low_%": pct(R[:, 8] == 1), "R_pullback_low_vs_H1_med_%": med(100 * R[:, 9]),
            "B_breakout_above_H1_%": pct(B == 1), "B_fail_rsi40_%": pct(B == 0), "B_timeout_%": pct(B == -1),
            "B_bars_to_breakout_med": med(rc[B == 1, 12]), "B_ret_reclaim_to_+20_med_%": med(100 * rc[:, 13]),
            "B_ret_reclaim_to_+20_mean_%": round(100 * float(np.nanmean(rc[:, 13])), 3) if len(rc) else None,
            "path_n_full_cycle": int(len(rc))}


def summ2(M):
    x = P2[M]; pb = x[x[:, 0] == 1]; R = pb[np.isfinite(pb[:, 2])]; h = R[R[:, 2] == 1]; B = h[:, 5]
    return {"starts": int(len(x)), "test_RSI_below50_within40_%": pct(x[:, 0] == 1), "bars_to_test_med": med(pb[:, 1]),
            "hold_reclaim50_%": pct(R[:, 2] == 1), "fail_below40_%": pct(R[:, 2] == 0), "timeout_%": pct(R[:, 2] == -1),
            "test_depth_minRSI_med": med(R[:, 3]),
            "B_breakout_above_prior_high_%": pct(B == 1), "B_fail_rsi40_%": pct(B == 0), "B_timeout_%": pct(B == -1),
            "B_ret_hold_to_+20_med_%": med(100 * h[:, 7]), "B_ret_hold_to_+20_mean_%": round(100 * float(np.nanmean(h[:, 7])), 3) if len(h) else None,
            "n_holds": int(len(h))}


d1, d2 = D[s1], D[s2]
R = {"phase1": {"ALL": summ1(np.ones(len(s1), bool)), "MINE": summ1(window(d1, MINE)), "VERIFY": summ1(window(d1, VERIFY))},
     "phase2": {"ALL": summ2(np.ones(len(s2), bool)), "MINE": summ2(window(d2, MINE)), "VERIFY": summ2(window(d2, VERIFY))}}
# phase-1 breakout odds by retest depth (descriptive)
x = P1[np.isfinite(P1[:, 11])]
R["phase1"]["B_by_depth"] = {lab: {"n": int(m.sum()), "breakout_%": pct(x[m, 11] == 1), "ret20_med_%": med(100 * x[m, 13])}
                             for lab, m in (("minRSI>=45", x[:, 7] >= 45), ("40-45", (x[:, 7] >= 40) & (x[:, 7] < 45)), ("30-40", x[:, 7] < 40))}
R["phase1"]["B_by_higher_low"] = {lab: {"n": int(m.sum()), "breakout_%": pct(x[m, 11] == 1), "ret20_med_%": med(100 * x[m, 13])}
                                  for lab, m in (("higher_low", x[:, 8] == 1), ("lower_low", x[:, 8] == 0))}
json.dump(R, open(f"{H}/RESULT.json", "w"), indent=1)
print(json.dumps(R, indent=1))
