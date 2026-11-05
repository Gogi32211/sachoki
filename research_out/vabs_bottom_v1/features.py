"""VABS_BOTTOM_V1 — VABS NS / ND, WICK WP↑ / WP↓ and the bottom context on every bar of the stitched 20-year 1D frame
(SPEC.md). NO outcomes are read.
  ns, nd   = backend/vabs_engine.compute_vabs (the app's VABS row NS / ND)
  wp_up/dn = backend/wick_engine.compute_wick (the app's WICK row WP↑ / WP↓, Pine 3112_2C defaults)
  rev      = min(low[t-1], low[t]) is the lowest low of bars t-19..t (same definition as WICK_WP_CTX_V1)
Warm-up: compute_vabs uses rolling(min_periods=1); the first 25 bars of every ticker are dropped (maturity contract)."""
import os, sys, time
for _v in ("VECLIB_MAXIMUM_THREADS", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ[_v] = "1"
import numpy as np, pandas as pd
from multiprocessing import Pool
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import logging; logging.disable(logging.WARNING)
from wick_engine import compute_wick
from vabs_engine import compute_vabs
H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
WARM = 25
COLS = ("ns", "nd", "wp_up", "wp_dn", "rev")


def sh(x, k):
    return np.r_[np.full(k, np.nan), x[:-k]] if k else x


def run(args):
    tk, d, o, h, l, c, v = args
    n = len(c)
    if n < WARM + 10:
        return None
    df = pd.DataFrame({"open": o, "high": h, "low": l, "close": c, "volume": v})
    W = compute_wick(df[["open", "high", "low", "close"]])
    V = compute_vabs(df)
    pl = np.minimum(l, sh(l, 1))
    rev = np.isfinite(pl) & (pl <= pd.Series(l).rolling(20, min_periods=20).min().to_numpy() + 1e-12)
    out = pd.DataFrame({"ticker": tk, "d": d,
                        "ns": V.ns.to_numpy(bool), "nd": V.nd.to_numpy(bool),
                        "wp_up": W.WICK_BULL_PATTERN.to_numpy(bool), "wp_dn": W.WICK_BEAR_PATTERN.to_numpy(bool),
                        "rev": rev}).iloc[WARM:]
    return out[out[list(COLS)].any(axis=1)]


if __name__ == "__main__":
    t0 = time.time()
    B = pd.read_parquet(STITCHED, columns=["ticker", "d", "open", "high", "low", "close", "volume"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    B["d"] = B.d.astype(str)
    assert not B.duplicated(["ticker", "d"]).any(), "duplicate (ticker, d) rows"
    jobs = [(tk, g.d.to_numpy(), *(g[k].to_numpy(float) for k in ("open", "high", "low", "close", "volume"))) for tk, g in B.groupby("ticker", sort=False)]
    del B
    parts = []
    with Pool(5) as P:
        for df in P.imap_unordered(run, jobs, chunksize=16):
            if df is not None and len(df):
                parts.append(df)
    F = pd.concat(parts, ignore_index=True)
    F.to_parquet(f"{H}/data/vabs_ctx.parquet", index=False)
    print("rows", len(F), {k: int(F[k].sum()) for k in COLS},
          {"ns&rev": int((F.ns & F.rev).sum()), "nd&rev": int((F.nd & F.rev).sum())}, f"[{time.time()-t0:.0f}s]", flush=True)
