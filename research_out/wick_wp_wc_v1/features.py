"""WICK_WP_WC_V1 — the WICK row's chips on every bar of the stitched 20-year 1D frame (SPEC.md). NO outcomes are read.
WP↑ / WP↓ / WC↑ / WC↓ come from backend/wick_engine.compute_wick itself (the app's code, default parameters = Pine 3112_2C),
run per ticker on (open, high, low, close). Control breakouts for WC: close above (below) the combined high (low) of some
bar pair (p−1, p) with p 1..3 bars back — the WC geometry without the requirement that p was a WP pattern bar.
Descriptive: backend/wick2.compute (🕯 W2 relative rule)."""
import os, sys, time
for _v in ("VECLIB_MAXIMUM_THREADS", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ[_v] = "1"
import numpy as np, pandas as pd
from multiprocessing import Pool
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import logging; logging.disable(logging.WARNING)
from wick_engine import compute_wick
import wick2
H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"


def run(args):
    tk, d, o, h, l, c = args
    if len(c) < 5:
        return None
    df = pd.DataFrame({"open": o, "high": h, "low": l, "close": c})
    W = compute_wick(df)
    out = pd.DataFrame({"ticker": tk, "d": d,
                        "wp_up": W.WICK_BULL_PATTERN.to_numpy(bool), "wp_dn": W.WICK_BEAR_PATTERN.to_numpy(bool),
                        "wc_up": W.WICK_BULL_CONFIRM.to_numpy(bool), "wc_dn": W.WICK_BEAR_CONFIRM.to_numpy(bool)})
    hh = np.maximum(h, np.r_[np.nan, h[:-1]]); ll = np.minimum(l, np.r_[np.nan, l[:-1]])     # combined high / low of (p−1, p)
    bu = np.zeros(len(c), bool); bd = np.zeros(len(c), bool)
    for k in (1, 2, 3):
        ph = np.r_[np.full(k, np.nan), hh[:-k]]; pl = np.r_[np.full(k, np.nan), ll[:-k]]
        bu |= c > ph; bd |= c < pl
    out["bo_up"] = bu; out["bo_dn"] = bd
    w2 = wick2.compute(o, h, l, c)
    out["wk2"] = [x["wk2"] if x else "" for x in w2]; out["wk2_pos"] = [x["wk2_pos"] if x else "" for x in w2]
    out["wk2_col"] = [x["wk2_col"] if x else "" for x in w2]; out["wk2_strict"] = [bool(x and x["wk2_strict"]) for x in w2]
    keep = out[["wp_up", "wp_dn", "wc_up", "wc_dn", "bo_up", "bo_dn"]].any(axis=1) | (out.wk2 != "")
    return out[keep]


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
            if k % 2000 == 0:
                print(k, len(jobs), f"[{time.time()-t0:.0f}s]", flush=True)
    F = pd.concat(parts, ignore_index=True)
    for c_ in ("wk2", "wk2_pos", "wk2_col"):
        F[c_] = F[c_].astype("category")
    F.to_parquet(f"{H}/data/wick.parquet", index=False)
    print("rows", len(F), {k: int(F[k].sum()) for k in ("wp_up", "wp_dn", "wc_up", "wc_dn", "bo_up", "bo_dn", "wk2_strict")},
          "wk2", F.wk2.value_counts().to_dict(), f"[{time.time()-t0:.0f}s]", flush=True)
