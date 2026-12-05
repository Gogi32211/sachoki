"""SUPERTREND_HIST_V1 — features only (reads NO outcome: no R2 / M2 / A2, no forward bar). usage (repo root):
    taskpolicy -t 2 -l 2 backend/.venv/bin/python research_out/supertrend_hist_v1/features.py
The user's Pine v4 'Supertrend' (pasted 2026-12-05), transliterated line by line on the Book21 rename-stitched 1D frame, per ticker chain:
  atr   = atr(10)  (Wilder rma of tr(true), seeded by the sma of the first 10 values) — changeATR = true (default)
  up    = hl2 − 3·atr ; up1 = nz(up[1], up) ; up := close[1] > up1 ? max(up, up1) : up
  dn    = hl2 + 3·atr ; dn1 = nz(dn[1], dn) ; dn := close[1] < dn1 ? min(dn, dn1) : dn
  trend = nz(trend[1], 1) ; trend := trend == −1 and close > dn1 ? 1 : trend == 1 and close < up1 ? −1 : trend
  buy   = trend == 1 and trend[1] == −1 ; sell = trend == −1 and trend[1] == 1
Everything at bar t uses bars ≤ t only. Output data/st.parquet (row-aligned to the frame sorted by ticker, d)."""
import os, sys, time, json, hashlib
import numpy as np, pandas as pd
from numba import njit
H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
PERIOD, MULT = 10, 3.0
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)


@njit(cache=False)
def supertrend(h, l, c, starts, ends, period, mult):
    n = len(c)
    up_o = np.full(n, np.nan); dn_o = np.full(n, np.nan); tr_o = np.zeros(n, np.int8)
    buy = np.zeros(n, np.bool_); sell = np.zeros(n, np.bool_); age = np.zeros(n, np.int32); run = np.zeros(n, np.int32)
    a = 1.0 / period
    for s, e in zip(starts, ends):
        atr = np.nan; acc = 0.0; prev_up = np.nan; prev_dn = np.nan; prev_tr = 1; r = 0
        for i in range(s, e):
            k = i - s; age[i] = k
            if k == 0:
                tr = h[i] - l[i]                                       # tr(true): previous close na → high − low
            else:
                tr = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
            if k < period - 1:
                acc += tr
            elif k == period - 1:
                acc += tr; atr = acc / period                          # rma seed = sma of the first `period` values
            else:
                atr = a * tr + (1 - a) * atr
            hl2 = (h[i] + l[i]) / 2
            up = hl2 - mult * atr; dn = hl2 + mult * atr               # na while atr is na
            up1 = prev_up if prev_up == prev_up else up               # nz(up[1], up)
            dn1 = prev_dn if prev_dn == prev_dn else dn
            if k > 0 and c[i - 1] > up1:                               # na comparisons are false, as in Pine
                up = max(up, up1)
            if k > 0 and c[i - 1] < dn1:
                dn = min(dn, dn1)
            t = prev_tr
            if t == -1 and c[i] > dn1:
                t = 1
            elif t == 1 and c[i] < up1:
                t = -1
            buy[i] = k > 0 and t == 1 and prev_tr == -1; sell[i] = k > 0 and t == -1 and prev_tr == 1
            r = 0 if (buy[i] or sell[i]) else r + 1; run[i] = r
            up_o[i] = up; dn_o[i] = dn; tr_o[i] = t
            prev_up = up; prev_dn = dn; prev_tr = t
    return up_o, dn_o, tr_o, buy, sell, age, run


def pine_reference(h, l, c, period=PERIOD, mult=MULT):
    """plain-python transliteration (independent of the numba loop) for the self-parity check."""
    n = len(c); tr = np.r_[h[0] - l[0], np.maximum.reduce([h[1:] - l[1:], abs(h[1:] - c[:-1]), abs(l[1:] - c[:-1])])]
    atr = np.full(n, np.nan)
    for i in range(n):
        if i == period - 1: atr[i] = tr[:period].mean()
        elif i >= period: atr[i] = atr[i - 1] + (tr[i] - atr[i - 1]) / period
    up = (h + l) / 2 - mult * atr; dn = (h + l) / 2 + mult * atr; trend = np.ones(n, int)
    for i in range(n):
        up1 = up[i - 1] if i > 0 and not np.isnan(up[i - 1]) else up[i]
        dn1 = dn[i - 1] if i > 0 and not np.isnan(dn[i - 1]) else dn[i]
        if i > 0 and c[i - 1] > up1: up[i] = max(up[i], up1)
        if i > 0 and c[i - 1] < dn1: dn[i] = min(dn[i], dn1)
        t = trend[i - 1] if i > 0 else 1
        trend[i] = 1 if (t == -1 and c[i] > dn1) else (-1 if (t == 1 and c[i] < up1) else t)
    return up, dn, trend


if __name__ == "__main__":
    B = pd.read_parquet(STITCHED, columns=["ticker", "series", "sym", "d", "high", "low", "close"])
    B = B.sort_values(["ticker", "d"]).reset_index(drop=True); B["d"] = B.d.astype(str)
    tk = B.ticker.to_numpy(); n = len(B)
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1].astype(np.int64); ends = np.r_[starts[1:], n].astype(np.int64)
    h, l, c = (B[x].to_numpy(float) for x in ("high", "low", "close"))
    log("frame", n, B.d.min(), B.d.max(), "chains", len(starts))
    up, dn, tr, buy, sell, age, run = supertrend(h, l, c, starts, ends, PERIOD, MULT)
    log("supertrend done; buy", int(buy.sum()), "sell", int(sell.sum()))
    # self-parity: numba loop vs the plain transliteration on 20 random chains
    rng = np.random.default_rng(20261124); chk = []
    for j in rng.choice(len(starts), 20, replace=False):
        s, e = starts[j], ends[j]
        ru, rd, rt = pine_reference(h[s:e], l[s:e], c[s:e])
        chk.append(bool(np.array_equal(rt, tr[s:e]) and np.allclose(ru, up[s:e], equal_nan=True) and np.allclose(rd, dn[s:e], equal_nan=True)))
    log("self-parity", f"{sum(chk)}/20")
    out = pd.DataFrame({"ticker": B.ticker, "series": B.series, "sym": B.sym, "d": B.d, "trend": tr, "buy": buy, "sell": sell,
                        "up": up.astype(np.float32), "dn": dn.astype(np.float32), "age": age, "run": run})
    out.to_parquet(f"{H}/data/st.parquet", index=False)
    sha = hashlib.sha256(open(f"{H}/data/st.parquet", "rb").read()).hexdigest()[:16]
    json.dump({"rows": n, "chains": int(len(starts)), "buy": int(buy.sum()), "sell": int(sell.sum()), "self_parity": f"{sum(chk)}/20",
               "d_min": B.d.min(), "d_max": B.d.max(), "st_sha16": sha}, open(f"{H}/data/features_meta.json", "w"), indent=1)
    log("wrote data/st.parquet", sha)
