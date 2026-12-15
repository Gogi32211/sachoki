"""OSC3_W_V1 — features only (no outcome). Plan approved 2026-12-16 ("ki").
The user's six weekly oscillators (TradingView layout NOV 26, read 2026-12-16), computed on WEEKLY bars built from the Book21
stitched daily frame (per chain; week = Mon..Fri, bar stamped on the LAST trading day of the week → Book21 enters next open):
  RSI 14 (close) with its SMA 55 · CCI 20 (hlc3) with SMA 14 · Awesome Oscillator SMA5−SMA34 (hl2) ·
  Stochastic RSI 3,3,14,14 · MACD 12/26 with SMA 9 signal (CM_MacD_Ult) · WaveTrend 10/21 (Market Cipher B: wt1, wt2 = SMA4).
Families from the descriptive correlation run 2026-12-16 (600 liquid tickers, Δ Spearman RSI–CCI 0.79, AO–MACD 0.81, MACD–WT 0.85):
  A = RSI, CCI   B = AO, MACD, WT   C = Stoch RSI.
Turn-up event (week j): RSI crosses above its SMA55 · CCI above its SMA14 · AO turns up (ao[j] > ao[j−1] ≤ ao[j−2]) ·
  K crosses above D · MACD above signal · wt1 above wt2.
LOW(j)  = in weeks j−6..j any of RSI < 40, CCI < −100, Stoch K < 20, wt1 < −53.
famX(j) = a member of family X has a turn-up event in weeks j−2..j.  G(j) = famA + famB + famC (0..3).
Onsets: arm3 = LOW & G = 3 & G(j−1) < 3 · on2 = LOW & G = 2 & G(j−1) < 2 · ctl1 = LOW & G = 1 & a turn-up event in week j.
Warm-up: the first 90 weekly bars of a chain are not used (RSI SMA55 needs 69). Rows kept = liquid-500 EVAL rows
(research_out/up_combo_mine_v1/data/rows.parquet) that are week-end rows. r60 = close(t)/close(t−60) − 1 (daily, chain).
→ data/rows.parquet, data/meta.json"""
import os, sys, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H); ROOT = os.path.dirname(RO)
sys.path.insert(0, f"{RO}/protocol_v2"); sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, numba  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
WARM = 90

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
valid = np.isfinite(rsi) & np.isfinite(rsim) & np.isfinite(ccim) & np.isfinite(dd) & np.isfinite(sig) & np.isfinite(w2) & np.isfinite(ao)
same = np.r_[False, tid[1:] == tid[:-1]]; same2 = np.r_[False, False, (tid[2:] == tid[:-2])]


def lag(x, n):
    y = np.roll(x, n); y[:n] = np.nan if x.dtype.kind == "f" else False; return y


def xup(a, b): return same & (a > b) & (lag(a, 1) <= lag(b, 1))


ev = {"RSI": xup(rsi, rsim), "CCI": xup(cci, ccim), "AO": same2 & (ao > lag(ao, 1)) & (lag(ao, 1) <= lag(ao, 2)),
      "STOCH": xup(k, dd), "MACD": xup(mac, sig), "WT": xup(w1, w2)}
ext = (rsi < 40) | (cci < -100) | (k < 20) | (w1 < -53)
g = pd.Series(tid)


def win_any(x, n):   # any of weeks j−n+1..j within the chain
    return pd.Series(x.astype(float)).groupby(g).transform(lambda s: s.rolling(n, min_periods=1).max()).to_numpy() > 0


LOW = win_any(ext & valid, 7)
fam = {"A": win_any((ev["RSI"] | ev["CCI"]) & valid, 3), "B": win_any((ev["AO"] | ev["MACD"] | ev["WT"]) & valid, 3),
       "C": win_any(ev["STOCH"] & valid, 3)}
G = fam["A"].astype(int) + fam["B"].astype(int) + fam["C"].astype(int); Gp = np.where(same, lag(G, 1), 0)
anyev = np.zeros(len(W), bool)
for v in ev.values(): anyev |= v
W["valid"] = valid; W["LOW"] = LOW; W["G"] = G; W["Gprev"] = Gp; W["anyev"] = anyev & valid
for f_ in "ABC": W[f"fam{f_}"] = fam[f_]
for n_, v in ev.items(): W[f"e_{n_}"] = v & valid
W["arm3"] = valid & LOW & (G == 3) & (Gp < 3); W["on2"] = valid & LOW & (G == 2) & (Gp < 2); W["ctl1"] = valid & LOW & (G == 1) & W.anyev.to_numpy()
W["rsi"], W["cci"], W["stk"], W["wt1"] = rsi, cci, k, w1
R = pd.read_parquet(f"{RO}/up_combo_mine_v1/data/rows.parquet", columns=["row", "sym", "d"])
O = R.merge(W.drop(columns=["o", "h", "l", "c"]), on="row", how="inner")
c = pd.Series(bk.c); O["r60"] = (c / c.groupby(tk, sort=False).shift(60) - 1).to_numpy()[O.row.to_numpy()]
O = O[O.valid].drop(columns=["valid"]).sort_values(["tk", "d"]).reset_index(drop=True)
O.to_parquet(f"{H}/data/rows.parquet", index=False)
yr = O.d.str[:4]
meta = {"weekly_bars": int(len(W)), "chains": int(len(starts)), "rows_liquid_weekend": int(len(O)), "tickers": int(O.tk.nunique()),
        "d_min": O.d.min(), "d_max": O.d.max(), "dup_tk_d": int(O.duplicated(["tk", "d"]).sum()),
        "rate_per_week": {c_: round(float(O[c_].mean()), 4) for c_ in ["LOW", "arm3", "on2", "ctl1"] + [f"e_{n}" for n in ev]},
        "arm3_by_year": O[O.arm3].groupby(yr[O.arm3]).size().to_dict(), "ctl1_by_year": O[O.ctl1].groupby(yr[O.ctl1]).size().to_dict()}
json.dump(meta, open(f"{H}/data/meta.json", "w"), indent=1, default=str); print(json.dumps(meta, indent=1, default=str))
