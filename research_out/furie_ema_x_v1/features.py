"""FURIE_EMA_X_V1 — point-in-time FURIE curve END (32 / 64 / 128) and EMA 20 / 50 / 200 crosses on the stitched 20-year 1D frame.
NO outcomes are read. Per bar t the FURIE formulas are fitted to closes t−N+1 .. t only (backend/furie.py bases, family rule, BIC),
and the fit is evaluated at t — the end of the curve, which does not repaint. Parity with furie._fit asserted before the run."""
import os, sys, time
for _v in ("VECLIB_MAXIMUM_THREADS", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ[_v] = "1"
import numpy as np, pandas as pd
from multiprocessing import Pool
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from furie import _sets, _fit, _bic, _allowed, PARAMS
H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
PAIRS = ((32, 20), (64, 50), (128, 200))
_Q: dict = {}


def _proj(N):
    """per family, per grid point: orthonormal basis U_r of the design matrix (the subspace pinv(rcond=1e-10) projects on)."""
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


def curve_end(c, N):
    """fitted price of the BIC-best formula at the window's last bar, per bar t (NaN until the window is full / has a close ≤ 0)."""
    n = len(c); out = np.full(n, np.nan)
    if n < N:
        return out
    W = np.lib.stride_tricks.sliding_window_view(c, N)
    ok = np.isfinite(W).all(1) & (W > 0).all(1)
    if not ok.any():
        return out
    Y = 100 * np.log(W[ok]); idx = np.flatnonzero(ok) + N - 1
    sel = _allowed(N); Q = _proj(N); ss = (Y ** 2).sum(1); m = len(Y)
    bic = np.full((len(sel), m), np.inf); L1 = np.zeros((len(sel), m))
    for fi, f in enumerate(sel):
        brss = np.full(m, np.inf)
        for U in Q[f]:
            Zc = Y @ U; rss = np.maximum(ss - (Zc ** 2).sum(1), 0.0)
            better = rss < brss
            brss = np.where(better, rss, brss); L1[fi] = np.where(better, Zc @ U[-1], L1[fi])
        bic[fi] = _bic(brss, N, PARAMS[f])
    out[idx] = np.exp(L1[bic.argmin(0), np.arange(m)] / 100)
    return out


def ref_end(c, N, t):
    """reference: furie._fit (pinv) on the one window ending at t, best BIC family, fitted value at t."""
    _FULL, _, _ = _sets(N)
    Y = 100 * np.log(c[t - N + 1: t + 1])[None, :]
    full = _fit(Y, {f: _FULL[f] for f in _allowed(N)})
    sel = _allowed(N); b = int(np.argmin([_bic(full[f][0], N, PARAMS[f])[0] for f in sel])); f = sel[b]
    rss, cf, gi = full[f]
    return float(np.exp((cf[0] @ _FULL[f][gi[0]][1].T)[-1] / 100))


def ema(c, k):
    e = pd.Series(c).ewm(span=k, adjust=False).mean().to_numpy()
    e[: 2 * k] = np.nan                                   # maturity: 2 spans of history before an EMA counts
    return e


def cross(a, b):
    """up / down cross of a over b at t (both finite on t and t−1)."""
    a1, b1 = np.r_[np.nan, a[:-1]], np.r_[np.nan, b[:-1]]
    f = np.isfinite(a) & np.isfinite(b) & np.isfinite(a1) & np.isfinite(b1)
    return f & (a > b) & (a1 <= b1), f & (a < b) & (a1 >= b1), f


def run(args):
    tk, d, c = args
    out = {"ticker": tk, "d": d}
    F = {N: curve_end(c, N) for N in (32, 64, 128)}
    for N, k in PAIRS:
        e = ema(c, k)
        up, dn, ok = cross(F[N], e); out[f"fx_up_{N}"], out[f"fx_dn_{N}"], out[f"ok_{N}"] = up, dn, ok
        up, dn, _ = cross(c, e); out[f"px_up_{k}"], out[f"px_dn_{k}"] = up, dn
    up, dn, _ = cross(F[32], F[128]); out["ff_up"], out["ff_dn"] = up, dn
    df = pd.DataFrame(out)
    return df[df[[f"ok_{N}" for N, _ in PAIRS]].any(axis=1)]


def parity(B):
    rng = np.random.default_rng(7); tks = rng.choice(B.ticker.unique(), min(6, B.ticker.nunique()), replace=False); tot = bad = 0
    for tk in tks:
        c = B[B.ticker == tk].close.to_numpy(float)[-700:]
        for N in (32, 64, 128):
            e = curve_end(c, N)
            for t in rng.choice(np.arange(N - 1, len(c)), min(25, max(0, len(c) - N)), replace=False):
                if not np.isfinite(e[t]):
                    continue
                tot += 1; r = ref_end(c, N, t)
                if abs(e[t] / r - 1) > 1e-6:
                    bad += 1
    print(f"parity {tot - bad}/{tot} within 1e-6", list(tks), flush=True)
    assert tot > 50 and bad / tot <= 0.005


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
        for k, df in enumerate(P.imap_unordered(run, jobs, chunksize=8)):
            parts.append(df)
            if k % 1000 == 0:
                print(k, len(jobs), f"[{time.time()-t0:.0f}s]", flush=True)
    F = pd.concat(parts, ignore_index=True)
    F.to_parquet(f"{H}/data/cross.parquet", index=False)
    print("rows", len(F), {c: int(F[c].sum()) for c in F.columns if c.startswith(("fx_", "px_", "ff_"))}, f"[{time.time()-t0:.0f}s]", flush=True)
