"""WICK_SEQ3_V1 — the WICK row's WP chips on EVERY bar of the stitched 20-year 1D frame and the three-bar sequences (SPEC.md).
NO outcomes are read. compute_wick = backend/wick_engine (app WICK row, Pine 3112_2C defaults), run on the full per-ticker bars."""
import os, sys, time
for _v in ("VECLIB_MAXIMUM_THREADS", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ[_v] = "1"
import numpy as np, pandas as pd
from multiprocessing import Pool
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import logging; logging.disable(logging.WARNING)
from wick_engine import compute_wick
H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"


def sh(x, k):
    return np.r_[np.zeros(k, bool), x[:-k]]


def run(args):
    tk, d, o, h, l, c = args
    if len(c) < 5:
        return None
    W = compute_wick(pd.DataFrame({"open": o, "high": h, "low": l, "close": c}))
    u, dn, wc = W.WICK_BULL_PATTERN.to_numpy(bool), W.WICK_BEAR_PATTERN.to_numpy(bool), W.WICK_BULL_CONFIRM.to_numpy(bool)
    udu = sh(u, 2) & sh(dn, 1) & u
    dud = sh(dn, 2) & sh(u, 1) & dn
    up5 = sum(sh(u, k).astype(np.int8) if k else u.astype(np.int8) for k in range(5))
    out = pd.DataFrame({"ticker": tk, "d": d, "wp_up": u, "wp_dn": dn, "udu": udu, "dud": dud, "up5": up5.astype(np.int8),
                        "udu_wc": sh(udu, 1) & wc})
    return out[out[["wp_up", "wp_dn", "udu", "dud", "udu_wc"]].any(axis=1)]


if __name__ == "__main__":
    t0 = time.time()
    B = pd.read_parquet(STITCHED, columns=["ticker", "d", "open", "high", "low", "close"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    B["d"] = B.d.astype(str)
    print("frame", len(B), B.ticker.nunique(), f"[{time.time()-t0:.0f}s]", flush=True)
    jobs = [(tk, g.d.to_numpy(), *(g[k].to_numpy(float) for k in ("open", "high", "low", "close"))) for tk, g in B.groupby("ticker", sort=False)]
    del B
    parts = []
    with Pool(5) as P:
        for k, df in enumerate(P.imap_unordered(run, jobs, chunksize=16)):
            if df is not None and len(df):
                parts.append(df)
            if k % 4000 == 0:
                print(k, len(jobs), f"[{time.time()-t0:.0f}s]", flush=True)
    F = pd.concat(parts, ignore_index=True)
    F.to_parquet(f"{H}/data/seq.parquet", index=False)
    print("rows", len(F), {k: int(F[k].sum()) for k in ("wp_up", "wp_dn", "udu", "dud", "udu_wc")}, f"[{time.time()-t0:.0f}s]", flush=True)
