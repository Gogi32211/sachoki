"""EDGE + RS filter table (user 2026-12-01 "ki, gaushvi"). DESCRIPTIVE. Base = any EDGE fire on t AND lake C:rs = 1. For each filter:
inside the base, WITH vs WITHOUT. Win/loss h5/h10/h20 (entry open t+1, exit close t+h), 20-day max up / max down, +10 % vs −10 % first.
Filters (all known at the close of t): RS age ≥ 21 (consecutive C:rs = 1 bars incl. t) · 🥇 lead-in-lag (v4:lead_lag) · 🕐 1H-DR on the
edge (v4:x_edge_h1dr) · 💎 $21-89 (C:band 1) · ⛔ sub-200 rally (close < EMA200 and EMA9 > EMA20 > EMA50) · 🕯️ mid close (close in
38-62 % of the day's range) · SPY↑ (C:spy 0/1). Earnings ≤ 5 d skipped (no 2004-21 data in the lake)."""
import os, sys, json
import numpy as np, pandas as pd
from numba import njit
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/backend")
from analytics import paths
from analytics.engine import Store
st = Store.get(); N = st.N; tid = np.asarray(st.tid); day = np.asarray(st.day).astype(np.int64)
elig = pd.read_parquet(paths.OUTCOMES, columns=["eligible"]).eligible.to_numpy(bool)
Bx = pd.read_parquet(paths.BARS, columns=["open", "high", "low", "close", "avg_vol_20d"])
o, hi, lo, c, av = (Bx[k].to_numpy(float) for k in ("open", "high", "low", "close", "avg_vol_20d")); del Bx
yr = np.array([int(x[:4]) for x in st.days])[day]
@njit(cache=False)
def fwd(o, c, tid, h):
    out = np.full(len(c), np.nan)
    for i in range(len(c) - h):
        if tid[i + h] == tid[i] and o[i + 1] > 0: out[i] = (c[i + h] / o[i + 1] - 1) * 100
    return out
@njit(cache=False)
def path(o, hi, lo, tid, h, t):
    n = len(o); mfe = np.full(n, np.nan); mae = np.full(n, np.nan); first = np.full(n, -9, np.int8)
    for i in range(n - h):
        if tid[i + h] != tid[i] or o[i + 1] <= 0: continue
        e = o[i + 1]; mx = -1e9; mn = 1e9; f = 0
        for j in range(i + 1, i + h + 1):
            up = hi[j] / e - 1; dn = lo[j] / e - 1
            if up > mx: mx = up
            if dn < mn: mn = dn
            if f == 0:
                if up >= t and dn <= -t: f = 2
                elif up >= t: f = 1
                elif dn <= -t: f = -1
        mfe[i] = mx * 100; mae[i] = mn * 100; first[i] = f
    return mfe, mae, first
@njit(cache=False)
def run_len(x, tid):
    out = np.zeros(len(x), np.int32)
    for i in range(len(x)):
        if x[i]: out[i] = (out[i - 1] + 1) if (i > 0 and tid[i - 1] == tid[i]) else 1
    return out
@njit(cache=False)
def ema(c, tid, span):
    a = 2.0 / (span + 1); out = np.full(len(c), np.nan); k = 0
    for i in range(len(c)):
        if i == 0 or tid[i - 1] != tid[i]: out[i] = c[i]; k = 1
        else: out[i] = a * c[i] + (1 - a) * out[i - 1]; k += 1
    return out
RET = {f"h{h}": fwd(o, c, tid, h) for h in (5, 10, 20)}
MFE, MAE, FIRST = path(o, hi, lo, tid, 20, 0.10)
EDGE = np.zeros(N, bool)
for n_ in [n for n in st.idx if n.startswith("EDGE:")] + ["v4:x_edges_any"]: EDGE[st.atom_rows(n_)] = True
def atom(nm):
    m = np.zeros(N, bool); m[st.atom_rows(nm)] = True; return m
RS = np.asarray(st.dense_arr("C:rs")) == 1; rsage = run_len(RS, tid)
band = np.asarray(st.dense_arr("C:band")); spy = np.asarray(st.dense_arr("C:spy"))
e9, e20, e50, e200 = (ema(c, tid, s) for s in (9, 20, 50, 200))
pos = np.zeros(N, np.int32); pos = run_len(np.ones(N, np.bool_), tid)
SUB200 = (c < e200) & (e9 > e20) & (e20 > e50) & (pos >= 200)
rng_ = hi - lo; cp = np.where(rng_ > 0, (c - lo) / np.where(rng_ > 0, rng_, 1), np.nan); MID = (cp >= 0.38) & (cp <= 0.62)
F = {"RS age ≥ 21 d (vs fresh 1-20)": rsage >= 21, "🥇 lead-in-lag": atom("v4:lead_lag"), "🕐 1H-DR on the edge": atom("v4:x_edge_h1dr"),
     "💎 $21-89": band == 1, "⛔ sub-200 rally": SUB200, "🕯️ mid close 38-62 %": MID, "SPY↑ (above its trend)": np.isin(spy, (0, 1))}
U_all = elig & np.isfinite(MFE) & np.isfinite(RET["h20"])
rk = pd.Series(c * av).where(U_all).groupby(day).rank(ascending=False, method="first").to_numpy(); U_liq = U_all & (rk <= 500)
BASE = EDGE & RS
def summ(a):
    if len(a) < 30: return None
    out = {"n": int(len(a)), "days": int(len(np.unique(day[a])))}
    for k in ("h5", "h10", "h20"):
        r = RET[k][a]; w, l = r[r > 0], r[r <= 0]
        out[k] = {"win%": round(float((r > 0).mean() * 100), 1), "PF": round(float(w.sum() / max(-l.sum(), 1e-9)), 2), "mean": round(float(r.mean()), 2)}
    out["max_up_med"] = round(float(np.median(MFE[a])), 1); out["max_down_med"] = round(float(np.median(MAE[a])), 1)
    out["first+10"] = round(float((FIRST[a] == 1).mean() * 100), 1); out["first-10"] = round(float((FIRST[a] == -1).mean() * 100), 1)
    out["years_win%"] = {int(y): round(float(v) * 100, 1) for y, v in pd.Series(RET["h20"][a] > 0).groupby(yr[a]).mean().items()}
    return out
res = {"base": "EDGE any ∧ C:rs = 1", "filters": {}}
for un, U in (("liquid500", U_liq), ("all", U_all)):
    for pn, P in (("2004-21", yr <= 2021), ("2022-26", yr >= 2022)):
        b = BASE & U & P; res["filters"][f"{un} | {pn} | BASE"] = summ(np.flatnonzero(b))
        for fn, fm in F.items():
            w_ = summ(np.flatnonzero(b & fm)); wo = summ(np.flatnonzero(b & ~fm))
            yrs = None
            if w_ and wo:
                yd = {y: w_["years_win%"][y] - wo["years_win%"][y] for y in w_["years_win%"] if y in wo["years_win%"]}
                yrs = f"{sum(v > 0 for v in yd.values())}/{len(yd)}"
            res["filters"][f"{un} | {pn} | {fn}"] = {"with": w_, "without": wo, "share": round(float((b & fm).sum() / max(b.sum(), 1)), 3), "years_with_better_win": yrs}
            if w_ and wo:
                print(un, pn, fn, "share", res["filters"][f"{un} | {pn} | {fn}"]["share"], "| with", w_["h20"], w_["max_up_med"], w_["max_down_med"], w_["first+10"], w_["first-10"],
                      "| without", wo["h20"], wo["max_up_med"], wo["max_down_med"], wo["first+10"], wo["first-10"], "| yrs", yrs, flush=True)
json.dump(res, open(f"{H}/RESULT_FILTERS.json", "w"), indent=1, ensure_ascii=False); print("wrote")
