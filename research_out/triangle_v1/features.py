"""TRIANGLE_V1 — point-in-time △ triangle events on the stitched 20-year 1D frame (SPEC.md). NO outcomes are read.
A research copy of backend/ai_journal/triangles.py (1d config) with explicit causality:
  · a pivot at bar p exists only from bar p + k (k right-hand bars)
  · touches / pierces are counted on pivots that exist at the event bar
  · BREAK at bar b: first close beyond a line by pen after the last anchor a, with a + k < b (pattern knowable before the
    break) and b ≤ apex; no top-N line cap (the app keeps the 40 lines with most touches over the whole window)
  · FORM at bar t = a + k: the bar on which the last anchor becomes a pivot; no break in (a, t], apex > t
  · ACTIVE: bars t .. min(b, apex, a + STALE × len) − 1 — a forming triangle the app would list that day
  · tol per chunk = clip(0.5 × median ATR % of the chunk's first half, 0.5 %, 3 %) — bars before every kept event
Chunks of 800 bars, step 400; events kept only in a chunk's last 400 bars (the first chunk: all).
usage: backend/.venv/bin/python research_out/triangle_v1/features.py"""
import os, time
import numpy as np, pandas as pd
from multiprocessing import Pool
from numpy.lib.stride_tricks import sliding_window_view

H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
K, MIN_LEN, MAX_LEN = 3, 15, 250
FLAT, CONV_MAX, MIN_TOUCH, MIN_EACH, STALE, MAX_VIOL, MIN_GAP, START_GAP, MAX_HEIGHT = 0.03, 0.75, 6, 3, 0.5, 1, 4, 0.4, 1.0
CH, ST = 800, 400
COLS = ["ticker", "d", "kind", "i_local", "end_local", "type", "touches", "conv", "height", "len", "progress", "dir", "tol"]
TYPES = {("flat", "up"): "ascending", ("down", "flat"): "descending", ("down", "up"): "symmetric",
         ("down", "down"): "falling_wedge", ("up", "up"): "rising_wedge"}


def pivots(v, k, hi):
    n = len(v)
    if n < 2 * k + 1:
        return np.array([], int)
    w = sliding_window_view(v, 2 * k + 1); ext = w.max(1) if hi else w.min(1)
    idx = np.flatnonzero(v[k:n - k] == ext) + k; out = []
    for i in idx:
        if out and i - out[-1] <= k and v[i] == v[out[-1]]:
            out[-1] = i
        else:
            out.append(int(i))
    return np.array(out, int)


def lines(v, c, piv, upper, tol, pen):
    n = len(c)
    if len(piv) < 3:
        return None
    a_i, b_i = np.triu_indices(len(piv), 1); I, J = piv[a_i], piv[b_i]
    keep = (J - I >= MIN_GAP) & (J - I <= MAX_LEN); I, J = I[keep], J[keep]
    if not len(I):
        return None
    y0 = v[I]; s = (v[J] - y0) / (J - I); T = np.arange(n)
    L = y0[:, None] + s[:, None] * (T[None, :] - I[:, None])
    beyond = (c[None, :] > L * (1 + pen)) if upper else (c[None, :] < L * (1 - pen))
    viol = (beyond & (T[None, :] > I[:, None]) & (T[None, :] < J[:, None])).sum(1)
    aft = beyond & (T[None, :] > J[:, None]); b = np.where(aft.any(1), aft.argmax(1), n)
    ok = (viol <= MAX_VIOL) & (L[np.arange(len(I)), np.minimum(b, n - 1)] > 0)
    if not ok.any():
        return None
    I, J, y0, s, b, L = I[ok], J[ok], y0[ok], s[ok], b[ok], L[ok]
    Lp = L[:, piv]
    with np.errstate(divide="ignore", invalid="ignore"):
        dev = (v[piv][None, :] - Lp) / Lp
    if not upper:
        dev = -dev
    after = (piv[None, :] >= I[:, None]) & (Lp > 0)
    tch = np.cumsum(after & (np.abs(dev) <= tol), 1); prc = np.cumsum(after & (dev > 2 * tol), 1)
    return dict(I=I, J=J, y=y0, s=s, b=b, tch=tch, prc=prc, piv=piv)




def detect(h, l, c, tol):
    n = len(c); pen = 0.5 * tol
    U = lines(h, c, pivots(h, K, True), True, tol, pen); D = lines(l, c, pivots(l, K, False), False, tol, pen)
    if U is None or D is None:
        return []
    iu, ju, yu, su, bu = (U[x][:, None] for x in "IJysb"); il, jl, yl, sl, bl = (D[x][None, :] for x in "IJysb")
    den = su - sl
    pre = (den < 0) & (ju > il) & (jl > iu)
    if not pre.any():
        return []
    ui, li = np.nonzero(pre)
    iu, ju, yu, su, bu = (U[x][ui] for x in "IJysb"); il, jl, yl, sl, bl = (D[x][li] for x in "IJysb"); den = su - sl
    s = np.minimum(iu, il); a = np.maximum(ju, jl)
    Us, Ls = yu + su * (s - iu), yl + sl * (s - il); Ua, La = yu + su * (a - iu), yl + sl * (a - il)
    w0, wa = Us - Ls, Ua - La; hs = np.maximum(iu, il); Uh, Lh = yu + su * (hs - iu), yl + sl * (hs - il)
    with np.errstate(divide="ignore", invalid="ignore"):
        apex = (yl - yu + su * iu - sl * il) / den; height = (Uh - Lh) / Lh
    b = np.minimum(bu, bl); ln = a - s
    geo = ((w0 > 0) & (wa > 0) & (wa <= CONV_MAX * w0) & (apex > a) & (np.abs(iu - il) <= START_GAP * ln)
           & (ln >= MIN_LEN) & (ln <= MAX_LEN) & (b > a) & (Ls > 0) & (Lh > 0) & (height >= 2.5 * tol) & (height <= MAX_HEIGHT))
    out = []
    if not geo.any():
        return out
    # FORM: as of t = a + K — pivots ≤ a exist (a + K ≤ t); the pivot bars a-K+1..a are not yet pivots except a itself
    t = a + K
    def counts(X):
        pu = np.searchsorted(U["piv"], X, side="right") - 1; pl = np.searchsorted(D["piv"], X, side="right") - 1
        tu = np.where(pu >= 0, U["tch"][ui, np.maximum(pu, 0)], 0); tl = np.where(pl >= 0, D["tch"][li, np.maximum(pl, 0)], 0)
        ru = np.where(pu >= 0, U["prc"][ui, np.maximum(pu, 0)], 0); rl = np.where(pl >= 0, D["prc"][li, np.maximum(pl, 0)], 0)
        return tu, tl, ru + rl
    with np.errstate(divide="ignore", invalid="ignore"):
        du = (Ua - Us) / Us; dd = (La - Ls) / Ls
    dir_ = lambda x: np.where(np.abs(x) <= FLAT, "flat", np.where(x > 0, "up", "down"))
    typ = np.array([TYPES.get((p, q), "symmetric") for p, q in zip(dir_(du), dir_(dd))]) if geo.any() else None
    conv = np.where(w0 > 0, wa / w0, 9.0)
    tu, tl, pr = counts(t - K)                                 # pivots p with p + K ≤ t
    f_ok = geo & (b > t) & (apex > t) & (t < n) & (tu + tl >= MIN_TOUCH) & (tu >= MIN_EACH) & (tl >= MIN_EACH) & (pr == 0)
    act_end = np.minimum(np.minimum(b, np.ceil(apex)), np.floor(a + STALE * ln) + 1).astype(int)
    for q in np.flatnonzero(f_ok):
        out.append(("F", int(t[q]), int(act_end[q]), typ[q], int(tu[q] + tl[q]), float(conv[q]), float(height[q]), int(ln[q]),
                    float((t[q] - s[q]) / (apex[q] - s[q])), 0))
    tu, tl, pr = counts(b - K)                                 # pivots that exist at the break bar
    b_ok = geo & (b < n) & (a + K < b) & (b <= apex) & (tu + tl >= MIN_TOUCH) & (tu >= MIN_EACH) & (tl >= MIN_EACH) & (pr == 0)
    for q in np.flatnonzero(b_ok):
        out.append(("B", int(b[q]), int(b[q]), typ[q], int(tu[q] + tl[q]), float(conv[q]), float(height[q]), int(ln[q]),
                    float((b[q] - s[q]) / (apex[q] - s[q])), 1 if bu[q] <= bl[q] else -1))
    return out


def run_ticker(args):
    tkr, d, h, l, c, atrp = args
    n = len(c); rows = []
    if n < 60:
        return rows
    st = 0
    while True:
        e = min(st + CH, n); keep_lo = 0 if st == 0 else st + (CH - ST)
        med = np.nanmedian(atrp[st:st + (CH - ST)]) if st else np.nanmedian(atrp[st:st + 200])
        tol = float(np.clip(0.5 * med, 0.005, 0.03)) if np.isfinite(med) else 0.01
        for kind, i, ae, typ, tch, conv, hgt, ln, prog, dr in detect(h[st:e], l[st:e], c[st:e], tol):
            gi = st + i
            if gi < keep_lo or gi >= e:
                continue
            rows.append((tkr, d[gi], kind, gi, st + ae if kind == "F" else gi, typ, tch, conv, hgt, ln, prog, dr, tol))
        if e >= n:
            break
        st += ST
    if not rows:
        return rows
    # one row per (bar, kind, direction, triangle-vs-wedge): the pattern with the most touches; ACTIVE end = the latest
    E = pd.DataFrame(rows, columns=COLS); E["tri"] = ~E.type.str.endswith("wedge")
    E = E.sort_values("touches", ascending=False)
    endmax = E.groupby(["i_local", "kind", "dir", "tri"]).end_local.transform("max"); E["end_local"] = endmax
    E = E.drop_duplicates(["i_local", "kind", "dir", "tri"])
    return list(E.itertuples(index=False, name=None))


if __name__ == "__main__":
    t0 = time.time()
    B = pd.read_parquet(STITCHED, columns=["ticker", "d", "high", "low", "close", "atr_14"])
    B = B.sort_values(["ticker", "d"]).reset_index(drop=True)
    tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(B)]
    h, l, c = (B[x].to_numpy(float) for x in ("high", "low", "close")); atrp = B.atr_14.to_numpy(float) / c; D = B.d.astype(str).to_numpy()
    print(f"frame {len(B)} tickers {len(starts)} [{time.time()-t0:.0f}s]", flush=True)
    jobs = ((tk[s], D[s:e], h[s:e], l[s:e], c[s:e], atrp[s:e]) for s, e in zip(starts, ends))
    out = []
    with Pool(5) as P:
        for j, r in enumerate(P.imap_unordered(run_ticker, jobs, chunksize=8)):
            out.extend(r)
            if j % 1000 == 0:
                print(f"{j} tickers, {len(out)} events [{time.time()-t0:.0f}s]", flush=True)
    E = pd.DataFrame(out, columns=COLS + ["tri"])
    E.to_parquet(f"{H}/data/events.parquet", index=False)
    print("events", len(E), E.groupby(["kind", "dir"]).size().to_dict(), E.type.value_counts().to_dict(), f"[{time.time()-t0:.0f}s]", flush=True)
