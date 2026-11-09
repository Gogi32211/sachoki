"""FURIE128_FLIP_V1 — point-in-time FURIE 192 end slope of every bar of the stitched 20-year 1D frame (SPEC.md). NO outcomes
are read. Same projection trick / parity check as furie_quiet_v1/features.py (s64 / s128 are taken from its quiet.parquet).
Per bar t the formula is fitted to closes t−191 .. t only (backend/furie.py) → s192 = fit[t] − fit[t−1] (rounded 2 = fu_sl)."""
import os, sys, time
for _v in ("VECLIB_MAXIMUM_THREADS", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ[_v] = "1"
import numpy as np, pandas as pd
from multiprocessing import Pool
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/furie_quiet_v1"); sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
from features import fast, STITCHED          # noqa: E402  (furie_quiet_v1/features.py)
from furie import describe                    # noqa: E402
N = 192


def run(args):
    tk, d, c = args
    s, _ = fast(c, N)
    df = pd.DataFrame({"ticker": tk, "d": d, "s192": s.astype(np.float32)})
    return df[np.isfinite(df.s192)]


def parity(B):
    rng = np.random.default_rng(7); tks = rng.choice(B.ticker.unique(), 8, replace=False); tot = ex = far = 0
    for tk in tks:
        c = B[B.ticker == tk].close.to_numpy(float)[-500:]
        ref = describe(c, N); s, _ = fast(c, N)
        for i, rr in enumerate(ref):
            if rr is None:
                assert not np.isfinite(s[i]); continue
            tot += 1; dd = abs(rr["fu_sl"] - s[i]); ex += dd < 1e-9; far += dd > 0.0100001
    print(f"parity s192 {ex}/{tot} exact, far {far}", list(tks), flush=True)
    assert tot > 0 and ex / tot >= 0.995 and far / tot <= 0.002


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
            if i % 2000 == 0:
                print(i, len(jobs), f"[{time.time()-t0:.0f}s]", flush=True)
    F = pd.concat(parts, ignore_index=True)
    F.to_parquet(f"{H}/data/s192.parquet", index=False)
    st = np.where(F.s192 >= 0.05, 1, np.where(F.s192 <= -0.05, -1, 0))
    print("rows", len(F), "share up/flat/down", [round(float((st == k).mean()), 3) for k in (1, 0, -1)], f"[{time.time()-t0:.0f}s]", flush=True)
