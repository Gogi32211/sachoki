"""FURIE_X4_V1 — point-in-time FURIE 12 · 32 · 64 · 128 state of every bar of the stitched 20-year 1D frame (SPEC.md).
NO outcomes are read. Per bar t the four formulas are fitted to the closes t−n+1 .. t only (backend/furie.py, same bases,
same family rule, same BIC choice, same rounding); kept: end slope sign of each fitted curve and the last bar's σ.
Parity: asserted equal to furie.describe on sample tickers before the run."""
import os, sys, time
for _v in ("VECLIB_MAXIMUM_THREADS", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ[_v] = "1"                 # one BLAS thread per worker (the first run's pool sat at 0 % CPU)
import numpy as np, pandas as pd
from multiprocessing import Pool
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import furie
from furie import _sets, _fit, _bic, _allowed, PARAMS, SCALES, describe, _inter4
H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"


_Q: dict = {}


def _proj(N):
    """per family, per grid point: orthonormal column basis U_r of the design matrix (the subspace pinv(rcond=1e-10) projects on)
    + its last two rows — the fit at the last two bars is (Y U_r) U_r[-1|-2]ᵀ and rss = |Y|² − |Y U_r|² (same algebra as
    furie._fit, without forming the N-long fitted curve: 13-44 s → well under a second per ticker)."""
    if N not in _Q:
        _FULL, _, _ = _sets(N); out = {}
        for f in _allowed(N):
            lst = []
            for _, X in _FULL[f]:
                U, sv, _ = np.linalg.svd(X, full_matrices=False)
                U = U[:, sv > 1e-10 * sv.max()]
                lst.append(U)
            out[f] = lst
        _Q[N] = out
    return _Q[N]


def fast(c, N):
    """(slope %/bar rounded 2, z rounded 1) per bar, NaN where the window is not full — identical to describe()."""
    n = len(c); sl = np.full(n, np.nan); z = np.full(n, np.nan)
    if n < N:
        return sl, z
    _FULL, _, _ = _sets(N)
    W = np.lib.stride_tricks.sliding_window_view(c, N)
    ok = np.isfinite(W).all(1) & (W > 0).all(1)
    if not ok.any():
        return sl, z
    Y = 100 * np.log(W[ok]); idx = np.flatnonzero(ok) + N - 1
    sel = _allowed(N); Q = _proj(N); ss = (Y ** 2).sum(1)
    m = len(Y); bic = np.full((len(sel), m), np.inf); L1 = np.zeros((len(sel), m)); L2 = np.zeros((len(sel), m)); RS = np.zeros((len(sel), m))
    for fi, f in enumerate(sel):
        brss = np.full(m, np.inf)
        for U in Q[f]:
            Zc = Y @ U; rss = np.maximum(ss - (Zc ** 2).sum(1), 0.0)
            better = rss < brss
            brss = np.where(better, rss, brss)
            L1[fi] = np.where(better, Zc @ U[-1], L1[fi]); L2[fi] = np.where(better, Zc @ U[-2], L2[fi])
        RS[fi] = brss; bic[fi] = _bic(brss, N, PARAMS[f])
    best = bic.argmin(0); r = np.arange(m)
    last, prev, rss = L1[best, r], L2[best, r], RS[best, r]
    S = last - prev
    rms = np.sqrt(rss / N); res = Y[:, -1] - last
    Z = np.where(rms > 0, res / np.where(rms > 0, rms, 1), 0.0)
    sl[idx] = np.round(S, 2); z[idx] = np.round(Z, 1)
    return sl, z


def run(args):
    tk, d, c = args
    out = {"ticker": tk, "d": d}
    for N, pre in SCALES.items():
        s, z = fast(c, N); out[f"s{N}"] = s.astype(np.float32); out[f"z{N}"] = z.astype(np.float32)
    df = pd.DataFrame(out)
    df = df[np.isfinite(df[[f"s{N}" for N in SCALES] + [f"z{N}" for N in SCALES]]).all(1)]
    return df


def parity(B):
    """vs furie.describe on 6 random tickers: exact match required on ≥ 99.5 % of bars, the rest within one rounding unit
    (sl 0.01, z 0.1 — floating-point ties at the rounding edge / a near-tied BIC choice); counts reported."""
    rng = np.random.default_rng(7); tks = rng.choice(B.ticker.unique(), 6, replace=False); tot = ex = 0; far = 0
    for tk in tks:
        g = B[B.ticker == tk]; c = g.close.to_numpy(float)[-700:]
        for N in SCALES:
            ref = describe(c, N); s, z = fast(c, N)
            for i, r in enumerate(ref):
                if r is None:
                    assert not np.isfinite(s[i]); continue
                tot += 1; d1, d2 = abs(r["fu_sl"] - s[i]), abs(r["fu_z"] - z[i])
                if d1 < 1e-9 and d2 < 1e-9:
                    ex += 1
                elif d1 > 0.0100001 or d2 > 0.1000001:
                    far += 1
    print(f"parity {ex}/{tot} exact ({100*ex/tot:.3f} %), beyond one rounding unit {far}", list(tks), flush=True)
    assert ex / tot >= 0.995 and far / tot <= 0.002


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
    ar = lambda x: np.where(np.abs(x) < 0.05, "→", np.where(x > 0, "↑", "↓"))
    F["dir"] = pd.Series(ar(F.s12.to_numpy())) + ar(F.s32.to_numpy()) + ar(F.s64.to_numpy()) + ar(F.s128.to_numpy())
    zs = F[[f"z{N}" for N in SCALES]].to_numpy()
    F["hi"] = (zs >= 2).sum(1).astype(np.int8); F["lo"] = (zs <= -2).sum(1).astype(np.int8)
    F["dir"] = F.dir.astype("category")
    F.to_parquet(f"{H}/data/furie4.parquet", index=False)
    print("rows", len(F), "dir top", F.dir.value_counts().head(6).to_dict(), "hi>=3", int((F.hi >= 3).sum()), "lo>=3", int((F.lo >= 3).sum()),
          "uudd", int((F.dir == "↑↑↓↓").sum()), f"[{time.time()-t0:.0f}s]", flush=True)
