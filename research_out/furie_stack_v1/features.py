"""FURIE_STACK_V1 — point-in-time FURIE curve ORDER flags for every bar of the stitched 20-year 1D frame (SPEC.md). NO outcomes.
Level F_N(t) = causal fit end (100·ln price) on closes t−N+1..t, slope s_N = fit[t] − fit[t−1] (= furie.describe fu_sl).
A   = price < F128 and price < F192 and F128 > F192 ; A12 = F12 < F128 and F12 < F192 and F128 > F192
B   = F128 < F192 and s192 <= −0.05 and s12 flips ↑ (s12 >= +0.05 and last non-flat s12 state before t was ↓)"""
import os, sys, time
for _v in ("VECLIB_MAXIMUM_THREADS", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ[_v] = "1"
import numpy as np, pandas as pd
from multiprocessing import Pool
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/furie_stack_case"); sys.path.insert(0, f"{RO}/furie_quiet_v1"); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from features import _proj, STITCHED          # noqa: E402,F401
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


def run(args):
    tk, d, c = args
    F, S = {}, {}
    for N in (12, 128, 192):
        F[N], S[N] = lvl(c, N)
    p = 100 * np.log(c)
    ok = np.isfinite(F[12]) & np.isfinite(F[128]) & np.isfinite(F[192])
    A = (p < F[128]) & (p < F[192]) & (F[128] > F[192])
    A12 = (F[12] < F[128]) & (F[12] < F[192]) & (F[128] > F[192])
    B = (F[128] < F[192]) & (S[192] <= -0.05) & flip(S[12])
    df = pd.DataFrame({"ticker": tk, "d": d, "A": A.astype(np.int8), "A12": A12.astype(np.int8), "B": B.astype(np.int8),
                       "gap128": (p - F[128]).astype(np.float32), "gap192": (p - F[192]).astype(np.float32)})
    return df[ok]


def parity(Bf):
    rng = np.random.default_rng(7); tks = rng.choice(Bf.ticker.unique(), 6, replace=False); tot = ex = 0
    for tk in tks:
        c = Bf[Bf.ticker == tk].close.to_numpy(float)[-450:]
        for N in (12, 128, 192):
            ref = describe(c, N); _, s = lvl(c, N)
            for i, rr in enumerate(ref):
                if rr is None:
                    continue
                tot += 1; ex += abs(rr["fu_sl"] - s[i]) < 1e-9
    print(f"parity slope {ex}/{tot} exact", flush=True); assert tot and ex / tot >= 0.995


if __name__ == "__main__":
    t0 = time.time()
    Bf = pd.read_parquet(STITCHED, columns=["ticker", "d", "close"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    Bf["d"] = Bf.d.astype(str); print("frame", len(Bf), flush=True)
    parity(Bf)
    jobs = [(tk, g.d.to_numpy(), g.close.to_numpy(float)) for tk, g in Bf.groupby("ticker", sort=False)]; del Bf
    parts = []
    with Pool(5) as P:
        for i, df in enumerate(P.imap_unordered(run, jobs, chunksize=8)):
            parts.append(df)
            if i % 4000 == 0:
                print(i, len(jobs), f"[{time.time()-t0:.0f}s]", flush=True)
    X = pd.concat(parts, ignore_index=True); X.to_parquet(f"{H}/data/stack.parquet", index=False)
    print("rows", len(X), "A", round(X.A.mean() * 100, 2), "A12", round(X.A12.mean() * 100, 2), "B", round(X.B.mean() * 100, 2), f"[{time.time()-t0:.0f}s]", flush=True)
