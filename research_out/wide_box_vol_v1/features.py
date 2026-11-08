"""WIDE_BOX_VOL_V1 — features only (NO outcomes are read). Reads the rename-stitched 1D frame (the Book21 frame, same row order)
and writes data/events.parquet: one row per entry event (LOWER = first close in the box's lower third; BREAKOUT = first close above
the box top of t−1), with the signature fields computed from bars <= t (LOWER) / <= t−1 (BREAKOUT).
usage: backend/.venv/bin/python research_out/wide_box_vol_v1/features.py"""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__))
import numpy as np, pandas as pd
from numba import njit

STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
B = pd.read_parquet(STITCHED, columns=["ticker", "d", "open", "high", "low", "close", "volume"])
tk = B.ticker.to_numpy(); newt = np.r_[True, tk[1:] != tk[:-1]]; gid = (np.cumsum(newt) - 1).astype(np.int64)
o, h, l, c, v = (B[k].to_numpy(np.float64) for k in ("open", "high", "low", "close", "volume"))
log("rows", len(B))


@njit(cache=True)
def box_feats(h, l, c, v, gid, L):
    n = len(c); a = 2.0 / 51.0
    e50 = np.full(n, np.nan); cnt = np.zeros(n, np.int64)
    e = 0.0; k = 0
    for i in range(n):
        if i == 0 or gid[i] != gid[i - 1]:
            e = c[i]; k = 0
        else:
            e = a * c[i] + (1 - a) * e
        k += 1; cnt[i] = k
        if k > 100:
            e50[i] = e
    box = np.zeros(n, np.bool_); hi = np.full(n, np.nan); lo = np.full(n, np.nan)
    udv = np.full(n, np.nan); poc_up = np.zeros(n, np.bool_); dry = np.full(n, np.nan)
    for t in range(n):
        if cnt[t] < 100 + L + 50 or not (e50[t] == e50[t]) or not (e50[t - L] == e50[t - L]):
            continue
        s = t - L + 1
        H_ = -1e18; L_ = 1e18; above = 0
        for j in range(s, t + 1):
            if h[j] > H_: H_ = h[j]
            if l[j] < L_: L_ = l[j]
            if c[j] > e50[j]: above += 1
        hi[t] = H_; lo[t] = L_
        rg = H_ / L_ - 1 if L_ > 0 else np.nan
        if not (rg >= 0.15 and rg <= 0.35 and above >= 0.9 * L and e50[t] > e50[t - L]):
            continue
        box[t] = True
        up = 0.0; dn = 0.0; prof = np.zeros(20)
        for j in range(s, t + 1):
            if c[j] > c[j - 1]: up += v[j]
            elif c[j] < c[j - 1]: dn += v[j]
            tp = (h[j] + l[j] + c[j]) / 3.0
            b = int((tp - L_) / (H_ - L_) * 20) if H_ > L_ else 0
            b = min(max(b, 0), 19); prof[b] += v[j]
        udv[t] = up / dn if dn > 0 else np.inf
        poc_up[t] = np.argmax(prof) >= 10
        pv = 0.0
        for j in range(s - 50, s):
            pv += v[j]
        wv = 0.0
        for j in range(s, t + 1):
            wv += v[j]
        dry[t] = (wv / L) / (pv / 50.0) if pv > 0 else np.nan
    return box, hi, lo, udv, poc_up, dry


@njit(cache=True)
def events(box, hi, lo, c, gid, cool):
    n = len(c); typ = np.zeros(n, np.int8)            # 1 LOWER, 2 BREAKOUT
    lastL = -10**9; lastB = -10**9
    for t in range(1, n):
        if gid[t] != gid[t - 1]:
            lastL = -10**9; lastB = -10**9; continue
        if box[t]:
            third = lo[t] + (hi[t] - lo[t]) / 3.0
            inlow = c[t] <= third
            prev = box[t - 1] and c[t - 1] <= lo[t - 1] + (hi[t - 1] - lo[t - 1]) / 3.0
            if inlow and not prev and t - lastL > cool:
                typ[t] = 1; lastL = t
        if box[t - 1] and c[t] > hi[t - 1] and t - lastB > cool:
            typ[t] = 2 if typ[t] == 0 else 3; lastB = t
    return typ


out = []
for L in (40, 30, 50):
    box, hi, lo, udv, poc, dry = box_feats(h, l, c, v, gid, L)
    typ = events(box, hi, lo, c, gid, 20)
    sig = (udv >= 1.4) & poc
    # SIG age: consecutive box days with sig, up to and including t
    age = np.zeros(len(c), np.int32); run = 0
    for i in range(len(c)):
        run = run + 1 if (box[i] and sig[i] and (i > 0 and gid[i] == gid[i - 1])) else (1 if box[i] and sig[i] else 0); age[i] = run
    for kind, code in (("LOWER", (1, 3)), ("BREAKOUT", (2, 3))):
        r = np.flatnonzero(np.isin(typ, code))
        s_ = r - 1 if kind == "BREAKOUT" else r                               # signature as of the decision bar's box
        out.append(pd.DataFrame({"row": r, "L": L, "kind": kind, "ticker": tk[r], "d": B.d.to_numpy()[r],
                                 "udv": udv[s_], "poc_up": poc[s_], "dry": dry[s_], "sig": sig[s_], "sig_age": age[s_],
                                 "box_hi": hi[s_], "box_lo": lo[s_]}))
    log("L", L, "box share", round(float(box.mean()), 4), {k: int(np.isin(typ, cd).sum()) for k, cd in (("LOWER", (1, 3)), ("BREAKOUT", (2, 3)))})
E = pd.concat(out, ignore_index=True); E.to_parquet(f"{H}/data/events.parquet", index=False)
for (L, k), g in E.groupby(["L", "kind"]):
    print(L, k, "n", len(g), "SIG share", round(float(g.sig.mean()), 3), "udv>=1.4", round(float((g.udv >= 1.4).mean()), 3), "poc_up", round(float(g.poc_up.mean()), 3),
          "dry<0.85", round(float((g.dry < 0.85).mean()), 3), "2004-21 n", int(((g.d >= "2004-01-02") & (g.d <= "2021-09-30")).sum()))
log("done")
