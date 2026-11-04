"""WICK_WP_CTX_V1 — WP↑ and three price contexts on every bar of the stitched 20-year 1D frame (SPEC.md). NO outcomes are read.
wp_up = backend/wick_engine.compute_wick (the app's WICK row WP↑, Pine 3112_2C defaults). Contexts at bar t (bar 2 of the pair),
all from bars ≤ t:
  rev    — min(low[t-1], low[t]) is the lowest low of bars t-19..t (the pair made a fresh 20-bar low)
  flat   — the 20 bars before the pair (t-21..t-2): max high − min low ≤ 3 × ATR14[t-2]
  retest — L = max high of t-30..t-11; some close in t-10..t-2 > L (broke out); min(low[t-1], low[t]) ≤ L + 0.5 × ATR14[t-1]
           and close[t] > L (came back to the broken level and held)"""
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


def roll(x, w, f):
    s = pd.Series(x); return (s.rolling(w, min_periods=w).max() if f == "max" else s.rolling(w, min_periods=w).min()).to_numpy()


def sh(x, k):
    return np.r_[np.full(k, np.nan), x[:-k]] if k else x


def run(args):
    tk, d, o, h, l, c, a = args
    n = len(c)
    if n < 35:
        return None
    W = compute_wick(pd.DataFrame({"open": o, "high": h, "low": l, "close": c}))
    wp = W.WICK_BULL_PATTERN.to_numpy(bool)
    pl = np.minimum(l, sh(l, 1))
    rev = np.isfinite(pl) & (pl <= roll(l, 20, "min") + 1e-12)
    rng20 = sh(roll(h, 20, "max"), 2) - sh(roll(l, 20, "min"), 2)
    flat = np.isfinite(rng20) & (rng20 <= 3 * sh(a, 2))
    L = sh(roll(h, 20, "max"), 11)                                  # max high of t-30..t-11
    broke = np.zeros(n, bool)
    for k in range(2, 11):
        broke |= sh(c, k) > L
    retest = np.isfinite(L) & broke & (pl <= L + 0.5 * sh(a, 1)) & (c > L)
    df = pd.DataFrame({"ticker": tk, "d": d, "wp_up": wp, "rev": rev, "flat": flat, "retest": retest})
    return df[df[["wp_up", "rev", "flat", "retest"]].any(axis=1)]


if __name__ == "__main__":
    t0 = time.time()
    B = pd.read_parquet(STITCHED, columns=["ticker", "d", "open", "high", "low", "close", "atr_14"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    B["d"] = B.d.astype(str)
    jobs = [(tk, g.d.to_numpy(), *(g[k].to_numpy(float) for k in ("open", "high", "low", "close", "atr_14"))) for tk, g in B.groupby("ticker", sort=False)]
    del B
    parts = []
    with Pool(5) as P:
        for df in P.imap_unordered(run, jobs, chunksize=16):
            if df is not None and len(df):
                parts.append(df)
    F = pd.concat(parts, ignore_index=True)
    F.to_parquet(f"{H}/data/ctx.parquet", index=False)
    print("rows", len(F), {k: int(F[k].sum()) for k in ("wp_up", "rev", "flat", "retest")},
          {k: int((F[k] & F.wp_up).sum()) for k in ("rev", "flat", "retest")}, f"[{time.time()-t0:.0f}s]", flush=True)
