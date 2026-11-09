"""FURIE curve ORDER vs the matching EMA stack — outcome-free (no returns read). 1,500 random chain tickers, stitched 1D.
Curve level at t = causal fit end fit[t] (100·ln price) for N = 12 / 128 / 192 (same projection trick as furie_quiet_v1).
A  (dip inside rise)   : price < F128 and price < F192 and F128 > F192          ; A12 = same with F12 instead of price
B  (big falls, small turns): F128 < F192 and s192 <= −0.05 and s12 flips ↑ (first bar s12 >= +0.05 after last non-flat ↓)
EMA analogs: A ~ close < EMA26 & close < EMA34 & EMA26 > EMA34 ; B ~ EMA26 < EMA34 & EMA34 falling & EMA4 slope flips ↑
STOP rule (stated before): Jaccard >= 0.80 or P(EMA | FURIE) >= 0.80 → the FURIE order is an EMA-stack copy."""
import os, sys, json
for _v in ("VECLIB_MAXIMUM_THREADS", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS"):
    os.environ[_v] = "1"
import numpy as np, pandas as pd
RO = "/Users/sachoki/Desktop/sachoki-desktop/research_out"
sys.path.insert(0, f"{RO}/furie_quiet_v1"); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from features import _proj, STITCHED          # noqa: E402
from furie import _allowed, _bic, PARAMS, describe   # noqa: E402


def lvl(c, N):
    n = len(c); lv = np.full(n, np.nan); sl = np.full(n, np.nan)
    if n < N:
        return lv, sl
    W = np.lib.stride_tricks.sliding_window_view(c, N); ok = np.isfinite(W).all(1) & (W > 0).all(1)
    if not ok.any():
        return lv, sl
    Y = 100 * np.log(W[ok]); idx = np.flatnonzero(ok) + N - 1; sel = _allowed(N); Q = _proj(N); ss = (Y ** 2).sum(1); m = len(Y)
    bic = np.full((len(sel), m), np.inf); L = np.zeros((2, len(sel), m))
    for fi, f in enumerate(sel):
        brss = np.full(m, np.inf)
        for U in Q[f]:
            Zc = Y @ U; rss = np.maximum(ss - (Zc ** 2).sum(1), 0.0); b = rss < brss; brss = np.where(b, rss, brss)
            for j in range(2):
                L[j, fi] = np.where(b, Zc @ U[-1 - j], L[j, fi])
        bic[fi] = _bic(brss, N, PARAMS[f])
    best = bic.argmin(0); r = np.arange(m)
    lv[idx] = L[0, best, r]; sl[idx] = np.round(L[0, best, r] - L[1, best, r], 2)
    return lv, sl


def flip(s):
    st = np.where(s >= 0.05, 1.0, np.where(s <= -0.05, -1.0, 0.0)); st[~np.isfinite(s)] = np.nan
    last = pd.Series(np.where(st != 0, st, np.nan)).ffill().shift(1).to_numpy()
    return (st == 1) & (last == -1)


B = pd.read_parquet(STITCHED, columns=["ticker", "d", "close"]).sort_values(["ticker", "d"])
rng = np.random.default_rng(11); keep = rng.choice(B.ticker.unique(), 1500, replace=False)
B = B[B.ticker.isin(keep)]
# parity of the level: describe() has no level field, so check slope parity (same L) on 3 tickers
acc = {k: [] for k in ("A", "A12", "B", "eA", "eB", "ok")}
for tk, g in B.groupby("ticker", sort=False):
    c = g.close.to_numpy(float)
    if len(c) < 260:
        continue
    F = {}; S = {}
    for N in (12, 128, 192):
        F[N], S[N] = lvl(c, N)
    p = 100 * np.log(c)
    e = {s: 100 * np.log(pd.Series(c).ewm(span=s, adjust=False).mean().to_numpy()) for s in (4, 26, 34)}
    ok = np.isfinite(F[192]) & np.isfinite(F[128]) & np.isfinite(F[12]) & (np.arange(len(c)) >= 200)
    A = (p < F[128]) & (p < F[192]) & (F[128] > F[192])
    A12 = (F[12] < F[128]) & (F[12] < F[192]) & (F[128] > F[192])
    Bm = (F[128] < F[192]) & (S[192] <= -0.05) & flip(S[12])
    eA = (p < e[26]) & (p < e[34]) & (e[26] > e[34])
    d4 = np.r_[np.nan, np.diff(e[4])]; up4 = d4 > 0; prev = np.r_[False, up4[:-1]]
    d34 = np.r_[np.nan, np.diff(e[34])]
    eB = (e[26] < e[34]) & (d34 < 0) & up4 & ~prev
    for k, v in (("A", A), ("A12", A12), ("B", Bm), ("eA", eA), ("eB", eB), ("ok", ok)):
        acc[k].append(v)
X = {k: np.concatenate(v) for k, v in acc.items()}; ok = X["ok"]


def cmp(f, e):
    f = X[f] & ok; e = X[e] & ok
    return {"share_furie": round(float(f.mean()) * 100, 2), "share_ema": round(float(e.mean()) * 100, 2),
            "jaccard": round(float((f & e).sum() / max((f | e).sum(), 1)), 3),
            "P(ema|furie)": round(float((f & e).sum() / max(f.sum(), 1)), 3), "P(furie|ema)": round(float((f & e).sum() / max(e.sum(), 1)), 3)}


out = {"bars": int(ok.sum()), "A_vs_ema": cmp("A", "eA"), "A12_vs_ema": cmp("A12", "eA"), "A_vs_A12": cmp("A", "A12"), "B_vs_ema": cmp("B", "eB")}
for k in ("A_vs_ema", "A12_vs_ema", "B_vs_ema"):
    o = out[k]; o["STOP_copy"] = o["jaccard"] >= 0.8 or o["P(ema|furie)"] >= 0.8
print(json.dumps(out, indent=1, ensure_ascii=False))
json.dump(out, open(f"{RO}/furie_stack_case/OVERLAP.json", "w"), indent=1, ensure_ascii=False)
