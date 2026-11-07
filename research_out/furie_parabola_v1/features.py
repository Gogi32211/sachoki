"""FURIE_PARABOLA_V1 — point-in-time FURIE 12 · 32 · 128 end slope and end curvature of every bar of the stitched 20-year
1D frame (SPEC.md). NO outcomes are read. Per bar t the formula is fitted to the closes t−n+1 .. t only (backend/furie.py, same
bases, family rule, BIC choice); kept: s = fit[t] − fit[t−1] (rounded 2, = furie.describe fu_sl) and k = fit[t] − 2 fit[t−1] +
fit[t−2] (rounded 3). Same projection trick as furie_x4_v1/features.py (fit at the last rows = (Y U) U[-i]ᵀ)."""
import os, sys, time
for _v in ("VECLIB_MAXIMUM_THREADS", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ[_v] = "1"
import numpy as np, pandas as pd
from multiprocessing import Pool
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from furie import _sets, _bic, _allowed, PARAMS, describe, fit_segment
H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
SC = (12, 32, 128)
_Q: dict = {}


def _proj(N):
    if N not in _Q:
        _FULL, _, _ = _sets(N); out = {}
        for f in _allowed(N):
            lst = []
            for _, X in _FULL[f]:
                U, sv, _ = np.linalg.svd(X, full_matrices=False)
                lst.append(U[:, sv > 1e-10 * sv.max()])
            out[f] = lst
        _Q[N] = out
    return _Q[N]


def fast(c, N):
    """(slope rounded 2, curvature rounded 3) per bar, NaN where the window is not full."""
    n = len(c); sl = np.full(n, np.nan); cu = np.full(n, np.nan)
    if n < N:
        return sl, cu
    W = np.lib.stride_tricks.sliding_window_view(c, N)
    ok = np.isfinite(W).all(1) & (W > 0).all(1)
    if not ok.any():
        return sl, cu
    Y = 100 * np.log(W[ok]); idx = np.flatnonzero(ok) + N - 1
    sel = _allowed(N); Q = _proj(N); ss = (Y ** 2).sum(1); m = len(Y)
    bic = np.full((len(sel), m), np.inf); L = np.zeros((3, len(sel), m))
    for fi, f in enumerate(sel):
        brss = np.full(m, np.inf)
        for U in Q[f]:
            Zc = Y @ U; rss = np.maximum(ss - (Zc ** 2).sum(1), 0.0); better = rss < brss
            brss = np.where(better, rss, brss)
            for j in range(3):
                L[j, fi] = np.where(better, Zc @ U[-1 - j], L[j, fi])
        bic[fi] = _bic(brss, N, PARAMS[f])
    best = bic.argmin(0); r = np.arange(m)
    f0, f1, f2 = L[0, best, r], L[1, best, r], L[2, best, r]
    sl[idx] = np.round(f0 - f1, 2); cu[idx] = np.round(f0 - 2 * f1 + f2, 3)
    return sl, cu


def run(args):
    tk, d, c = args
    out = {"ticker": tk, "d": d}
    for N in SC:
        s, k = fast(c, N); out[f"s{N}"] = s.astype(np.float32); out[f"k{N}"] = k.astype(np.float32)
    df = pd.DataFrame(out)
    return df[np.isfinite(df[[f"s{N}" for N in SC] + [f"k{N}" for N in SC]]).all(1)]


def parity(B):
    """slope: exact vs furie.describe on ≥ 99.5 % of bars (rest within 0.01); curvature: sign agrees with the curve
    furie.fit_segment draws on the chart (prices rounded to 4 dp there) wherever |k| ≥ 0.05, on ≥ 99 % of bars."""
    rng = np.random.default_rng(7); tks = rng.choice(B.ticker.unique(), 6, replace=False); tot = ex = far = 0; kt = ka = 0
    for tk in tks:
        g = B[B.ticker == tk]; c = g.close.to_numpy(float)[-400:]
        for N in SC:
            ref = describe(c, N); s, k = fast(c, N)
            for i, rr in enumerate(ref):
                if rr is None:
                    assert not np.isfinite(s[i]); continue
                tot += 1; d1 = abs(rr["fu_sl"] - s[i])
                ex += d1 < 1e-9; far += d1 > 0.0100001
            for i in range(N - 1, len(c), 7):
                if abs(k[i]) < 0.05:
                    continue
                fs = fit_segment(list(c[i - N + 1:i + 1]), ahead=1, N=N)
                y = 100 * np.log(np.array(fs["curves"][fs["best"]]["fit"][:N]))
                kt += 1; ka += np.sign(y[-1] - 2 * y[-2] + y[-3]) == np.sign(k[i])
    print(f"parity slope {ex}/{tot} exact, far {far}; curvature sign {ka}/{kt}", list(tks), flush=True)
    assert ex / tot >= 0.995 and far / tot <= 0.002 and ka / max(kt, 1) >= 0.99


if __name__ == "__main__":
    t0 = time.time()
    B = pd.read_parquet(STITCHED, columns=["ticker", "d", "close"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    B["d"] = B.d.astype(str)
    print("frame", len(B), B.ticker.nunique(), f"[{time.time()-t0:.0f}s]", flush=True)
    parity(B)
    jobs = [(tk, g.d.to_numpy(), g.close.to_numpy(float)) for tk, g in B.groupby("ticker", sort=False)]
    del B
    parts = []
    with Pool(5) as P:
        for i, df in enumerate(P.imap_unordered(run, jobs, chunksize=8)):
            parts.append(df)
            if i % 1000 == 0:
                print(i, len(jobs), f"[{time.time()-t0:.0f}s]", flush=True)
    F = pd.concat(parts, ignore_index=True)
    F.to_parquet(f"{H}/data/para.parquet", index=False)
    p12 = (F.s12 >= 0.05) & (F.k12 > 0.01); p32 = (F.s32 >= 0.05) & (F.k32 > 0.01); uu = (F.s12 >= 0.05) & (F.s32 >= 0.05)
    print("rows", len(F), "PARA12", int(p12.sum()), "PARA32", int(p32.sum()), "PARA2", int((p12 & p32).sum()), "UU", int(uu.sum()),
          f"[{time.time()-t0:.0f}s]", flush=True)
