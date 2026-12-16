"""DIV1_NL_V1 — features only (no outcome). User approved 2026-12-16 ("ki, daluqe da gaushvi").
Post-hoc from STOCH2_W_V1 (liquid-500, seen): div1 = the FIRST weekly Stoch RSI up-cross with price divergence (user's CRM arrow 1)
reached +10 % before its 6-week-low stop +5.1 / +3.4 / +3.8 pp more often than other crosses (MINE / VERIFY / HOLDOUT).
This study tests it on the RESERVED, never-examined NON-liquid universe. Weekly bars, Stoch RSI 3,3,14,14 kernel identical to stoch2_w_v1.
For an up-cross at week j (K[j] > D[j] & K[j-1] <= D[j-1]), p = the chain's previous up-cross:
  kmin6 = min K over weeks j-5..j, plow6 = min low over weeks j-5..j
  div1 = plow6[j] < plow6[p] & kmin6[j] > kmin6[p]            (arm)
  arm2 = kmin6[p] < 30 & j - p <= 16 & plow6[j] >= plow6[p]   (STOCH2 arm, excluded from the control as in the post-hoc cell)
  ctl  = every other up-cross (neither div1 nor arm2)
Rows kept: ALL week-end up-cross rows (every Book21 chain); liq = row is a liquid-500 EVAL row. test.py removes liq rows and the
point-in-time top-500. stop = plow6[j].
-> data/rows.parquet, data/meta.json"""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, numba  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
WARM = 40

bk = Book21(first="2004-01-02", last="2026-12-31")
tk = np.asarray(bk.tk).astype(str); D = pd.to_datetime(bk.D.astype(str))
df = pd.DataFrame({"tk": tk, "wk": D.to_period("W-FRI").astype(str), "o": bk.o, "h": bk.h, "l": bk.l, "c": bk.c, "row": np.arange(bk.n)})
W = df.groupby(["tk", "wk"], sort=False).agg(o=("o", "first"), h=("h", "max"), l=("l", "min"), c=("c", "last"), row=("row", "last")).reset_index()
W = W.sort_values("row").reset_index(drop=True)          # frame is sorted by (chain, date) → weeks in order within a chain
tid = pd.factorize(W.tk, sort=False)[0]; starts = np.r_[0, np.flatnonzero(np.diff(tid)) + 1]; ends = np.r_[starts[1:], len(W)]


@numba.njit(cache=True)
def sma(x, n, a, e, out):
    s = 0.0
    for i in range(a, e):
        s += x[i]
        if i - a >= n: s -= x[i - n]
        out[i] = s / n if i - a >= n - 1 else np.nan


@numba.njit(cache=True)
def ema(x, n, a, e, out):
    al = 2.0 / (n + 1); v = np.nan
    for i in range(a, e):
        if np.isnan(x[i]): out[i] = v; continue
        v = x[i] if np.isnan(v) else v + al * (x[i] - v); out[i] = v


@numba.njit(cache=True)
def kernel(h, l, c, starts, ends, warm):
    N = len(c); f = lambda: np.full(N, np.nan)
    rsi = f(); rsim = f(); cci = f(); ccim = f(); ao = f(); k = f(); dd = f(); mac = f(); sig = f(); w1 = f(); w2 = f()
    tp = (h + l + c) / 3.0; hl2 = (h + l) / 2.0
    t1 = f(); t2 = f(); t3 = f(); t4 = f()
    for s in range(len(starts)):
        a = starts[s]; e = ends[s]
        up = np.nan; dn = np.nan
        for i in range(a + 1, e):                                        # Wilder RSI 14
            ch = c[i] - c[i - 1]; u = max(ch, 0.0); d_ = max(-ch, 0.0)
            if np.isnan(up): up = u; dn = d_
            else: up += (u - up) / 14.0; dn += (d_ - dn) / 14.0
            if i - a >= 14: rsi[i] = 100.0 if dn == 0 else 100.0 - 100.0 / (1.0 + up / dn)
        sma(np.where(np.isnan(rsi), 0.0, rsi), 55, a, e, rsim)
        for i in range(a, e):
            if i - a < 14 + 55: rsim[i] = np.nan
        sma(tp, 20, a, e, t1)                                            # CCI 20 hlc3
        for i in range(a + 19, e):
            md = 0.0
            for j in range(i - 19, i + 1): md += abs(tp[j] - t1[i])
            md /= 20.0; cci[i] = (tp[i] - t1[i]) / (0.015 * md) if md > 0 else 0.0
        sma(np.where(np.isnan(cci), 0.0, cci), 14, a, e, ccim)
        for i in range(a, e):
            if i - a < 19 + 14: ccim[i] = np.nan
        sma(hl2, 5, a, e, t2); sma(hl2, 34, a, e, t3)                   # AO
        for i in range(a, e): ao[i] = t2[i] - t3[i]
        for i in range(a, e):                                            # Stoch RSI 3,3,14,14
            if i - a >= 14 + 13:
                mn = 1e18; mx = -1e18
                for j in range(i - 13, i + 1): mn = min(mn, rsi[j]); mx = max(mx, rsi[j])
                t4[i] = 100.0 * (rsi[i] - mn) / (mx - mn) if mx > mn else 50.0
        sma(np.where(np.isnan(t4), 0.0, t4), 3, a, e, k)
        for i in range(a, e):
            if i - a < 14 + 13 + 2: k[i] = np.nan
        sma(np.where(np.isnan(k), 0.0, k), 3, a, e, dd)
        for i in range(a, e):
            if i - a < 14 + 13 + 4: dd[i] = np.nan
        ema(c, 12, a, e, t1); ema(c, 26, a, e, t2)                       # MACD 12/26, SMA 9 signal
        for i in range(a, e): mac[i] = t1[i] - t2[i]
        sma(mac, 9, a, e, sig)
        ema(tp, 10, a, e, t1)                                            # WaveTrend 10/21
        for i in range(a, e): t2[i] = abs(tp[i] - t1[i])
        ema(t2, 10, a, e, t3)
        for i in range(a, e): t4[i] = (tp[i] - t1[i]) / (0.015 * t3[i]) if t3[i] > 0 else 0.0
        ema(t4, 21, a, e, w1); sma(w1, 4, a, e, w2)
        for i in range(a, min(a + warm, e)):
            rsi[i] = np.nan
    return rsi, rsim, cci, ccim, ao, k, dd, mac, sig, w1, w2


rsi, rsim, cci, ccim, ao, k, dd, mac, sig, w1, w2 = kernel(W.h.to_numpy(float), W.l.to_numpy(float), W.c.to_numpy(float), starts, ends, WARM)
valid = np.isfinite(rsi) & np.isfinite(k) & np.isfinite(dd)
g = pd.Series(tid)
same = np.r_[False, tid[1:] == tid[:-1]]
kprev = np.r_[np.nan, k[:-1]]; dprev = np.r_[np.nan, dd[:-1]]
x = valid & same & (k > dd) & (kprev <= dprev)
kmin6 = pd.Series(k).groupby(g).transform(lambda s_: s_.rolling(6, min_periods=6).min()).to_numpy()
plow6 = W.l.groupby(g).transform(lambda s_: s_.rolling(6, min_periods=6).min()).to_numpy()
pidx = np.full(len(W), -1); last = {}
for i in np.flatnonzero(x):
    t_ = tid[i]
    if t_ in last: pidx[i] = last[t_]
    last[t_] = i
hp = x & (pidx >= 0); p = np.where(hp, pidx, 0)
arm = hp & (kmin6[p] < 30) & ((np.arange(len(W)) - p) <= 16) & (plow6 >= plow6[p])
div1 = hp & (plow6 < plow6[p]) & (kmin6 > kmin6[p])
arm2 = arm & np.isfinite(plow6)
W["x"] = x; W["div1"] = div1 & np.isfinite(plow6); W["arm2"] = arm2; W["ctl"] = x & ~W["div1"].to_numpy() & ~arm2
W["stop"] = plow6; W["k"] = k; W["kmin6"] = kmin6; W["gap_w"] = np.where(hp, np.arange(len(W)) - p, -1)
R = pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet", columns=["row"])
LIQ = np.zeros(bk.n, bool); LIQ[R.row.to_numpy()] = True
O = W[W.x][["row", "tk", "div1", "arm2", "ctl", "stop", "k", "kmin6", "gap_w"]].copy()
O["sym"] = np.asarray(bk.B["sym"]).astype(str)[O.row.to_numpy()]; O["d"] = bk.D.astype(str)[O.row.to_numpy()]
O["liq"] = LIQ[O.row.to_numpy()]; O["ok"] = bk.ok[O.row.to_numpy()]
c = pd.Series(bk.c); O["r60"] = (c / c.groupby(tk, sort=False).shift(60) - 1).to_numpy()[O.row.to_numpy()]
O = O.sort_values(["tk", "d"]).reset_index(drop=True)
O.to_parquet(f"{H}/data/rows.parquet", index=False)
nl = O[~O.liq & O.ok]; yr = nl.d.str[:4]
meta = {"weekly_bars": int(len(W)), "chains": int(len(starts)), "crosses_all": int(len(O)), "crosses_nonliq_ok": int(len(nl)),
        "tickers_nonliq": int(nl.tk.nunique()), "d_min": O.d.min(), "d_max": O.d.max(), "dup_tk_d": int(O.duplicated(["tk", "d"]).sum()),
        "n_div1_nonliq": int(nl.div1.sum()), "n_ctl_nonliq": int(nl.ctl.sum()), "n_arm2_nonliq": int(nl.arm2.sum()),
        "check_liq_counts_match_stoch2": {"div1": int(O[O.liq].div1.sum()), "crosses": int(O.liq.sum())},
        "div1_nonliq_by_year": nl[nl.div1].groupby(yr[nl.div1]).size().to_dict()}
json.dump(meta, open(f"{H}/data/meta.json", "w"), indent=1, default=str); print(json.dumps(meta, indent=1, default=str))
