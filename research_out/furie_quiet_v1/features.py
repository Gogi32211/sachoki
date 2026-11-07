"""FURIE_QUIET_V1 — point-in-time FURIE 12 · 32 · 64 · 128 end slope and R² of every bar of the stitched 20-year 1D frame,
plus the 25-bar range (SPEC.md). NO outcomes are read. Per bar t the formula is fitted to closes t−N+1 .. t only
(backend/furie.py: same bases, family rule, BIC choice); kept s = fit[t] − fit[t−1] (rounded 2, = furie.describe fu_sl) and
r2 = round(100 (1 − rss_best / tss)) (= fu_r2). Same projection trick as furie_u64_v1/features.py.
rng25 = (max high − min low over t−24..t) / close[t] × 100."""
import os, sys, time
for _v in ("VECLIB_MAXIMUM_THREADS", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ[_v] = "1"
import numpy as np, pandas as pd
from multiprocessing import Pool
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from furie import _sets, _bic, _allowed, PARAMS, describe
H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
SC = (12, 32, 64, 128)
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
    """(slope rounded 2, R² int) per bar, NaN where the window is not full."""
    n = len(c); sl = np.full(n, np.nan); r2 = np.full(n, np.nan)
    if n < N:
        return sl, r2
    W = np.lib.stride_tricks.sliding_window_view(c, N)
    ok = np.isfinite(W).all(1) & (W > 0).all(1)
    if not ok.any():
        return sl, r2
    Y = 100 * np.log(W[ok]); idx = np.flatnonzero(ok) + N - 1
    sel = _allowed(N); Q = _proj(N); ss = (Y ** 2).sum(1); m = len(Y)
    tss = ((Y - Y.mean(1, keepdims=True)) ** 2).sum(1)
    bic = np.full((len(sel), m), np.inf); L = np.zeros((2, len(sel), m)); RSS = np.zeros((len(sel), m))
    for fi, f in enumerate(sel):
        brss = np.full(m, np.inf)
        for U in Q[f]:
            Zc = Y @ U; rss = np.maximum(ss - (Zc ** 2).sum(1), 0.0); better = rss < brss
            brss = np.where(better, rss, brss)
            for j in range(2):
                L[j, fi] = np.where(better, Zc @ U[-1 - j], L[j, fi])
        bic[fi] = _bic(brss, N, PARAMS[f]); RSS[fi] = brss
    best = bic.argmin(0); r = np.arange(m)
    sl[idx] = np.round(L[0, best, r] - L[1, best, r], 2)
    r2[idx] = np.where(tss > 0, np.round(100 * (1 - RSS[best, r] / np.where(tss > 0, tss, 1))), 0)
    return sl, r2


def run(args):
    tk, d, c, hi, lo = args
    out = {"ticker": tk, "d": d}
    for N in SC:
        s, q = fast(c, N); out[f"s{N}"] = s.astype(np.float32); out[f"r{N}"] = q.astype(np.float32)
    rng = (pd.Series(hi).rolling(25).max() - pd.Series(lo).rolling(25).min()).to_numpy() / c * 100
    out["rng25"] = rng.astype(np.float32)
    df = pd.DataFrame(out)
    return df[np.isfinite(df[[f"s{N}" for N in SC] + [f"r{N}" for N in SC]]).all(1)]


def parity(B):
    """slope and R²: exact vs furie.describe on ≥ 99.5 % of bars (rest within 0.01 / 1 point)."""
    rng = np.random.default_rng(7); tks = rng.choice(B.ticker.unique(), 6, replace=False); tot = ex = far = 0
    for tk in tks:
        g = B[B.ticker == tk]; c = g.close.to_numpy(float)[-400:]
        for N in SC:
            ref = describe(c, N); s, q = fast(c, N)
            for i, rr in enumerate(ref):
                if rr is None:
                    assert not np.isfinite(s[i]); continue
                tot += 1; d1 = abs(rr["fu_sl"] - s[i]); d2 = abs(rr["fu_r2"] - q[i])
                ex += (d1 < 1e-9) and (d2 < 1e-9); far += (d1 > 0.0100001) or (d2 > 1.0001)
    print(f"parity slope+r2 {ex}/{tot} exact, far {far}", list(tks), flush=True)
    assert ex / tot >= 0.995 and far / tot <= 0.002


if __name__ == "__main__":
    t0 = time.time()
    B = pd.read_parquet(STITCHED, columns=["ticker", "d", "high", "low", "close"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    B["d"] = B.d.astype(str)
    print("frame", len(B), B.ticker.nunique(), f"[{time.time()-t0:.0f}s]", flush=True)
    parity(B)
    jobs = [(tk, g.d.to_numpy(), g.close.to_numpy(float), g.high.to_numpy(float), g.low.to_numpy(float)) for tk, g in B.groupby("ticker", sort=False)]
    del B
    parts = []
    with Pool(5) as P:
        for i, df in enumerate(P.imap_unordered(run, jobs, chunksize=8)):
            parts.append(df)
            if i % 2000 == 0:
                print(i, len(jobs), f"[{time.time()-t0:.0f}s]", flush=True)
    F = pd.concat(parts, ignore_index=True)
    for N in SC:
        F[f"r{N}"] = F[f"r{N}"].astype(np.int8)
    F.to_parquet(f"{H}/data/quiet.parquet", index=False)
    q = (F.r12 < 15) & (F.r32 < 15) & (F.r64 >= 75)
    print("rows", len(F), "QUIET bars", int(q.sum()), f"share {q.mean():.4f}", "R2 12>=80", int((F.r12 >= 80).sum()), f"[{time.time()-t0:.0f}s]", flush=True)
