"""WICK_TRAP_V1 — WICK row chips with the direction of the pattern each WC breaks, plain breakouts, the screenshot chain and
CTX WRC on every bar of the stitched 20-year 1D frame (SPEC.md). NO outcomes are read.
WICK = backend/wick_engine.compute_wick (Pine 3112_2C defaults); W2 = backend/wick2; WRC = 'WRC' in bars.context_tokens of the
app's GOG engine (hist DB ≤ 2021, prod DB ≥ 2022, both read-only)."""
import os, sys, time
for _v in ("VECLIB_MAXIMUM_THREADS", "OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ[_v] = "1"
import numpy as np, pandas as pd, duckdb
from multiprocessing import Pool
sys.path.insert(0, "/Users/sachoki/Desktop/sachoki-desktop/backend")
import logging; logging.disable(logging.WARNING)
from wick_engine import compute_wick
import wick2
H = os.path.dirname(os.path.abspath(__file__))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
HIST_DB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/hist_data/studio_analytics.duckdb"
PROD_DB = "/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb"
WRC: dict = {}


def wrc_rows(db, lo, hi, all_rows=False):
    c = duckdb.connect(db, read_only=True)
    q = (f"select distinct ticker, cast(date as varchar)[:10] d, coalesce(context_tokens,'') like '%WRC%' w from bars "
         f"where universe<>'index' and date between '{lo}' and '{hi}'" + ("" if all_rows else " and context_tokens like '%WRC%'"))
    df = c.execute(q).fetchdf(); c.close()
    return df


def agreement():
    """hist vs prod on 2018-21 — the same bars scored by both runs of the engine."""
    a = wrc_rows(HIST_DB, "2018-01-01", "2021-12-31", True).groupby(["ticker", "d"]).w.max().reset_index()
    b = wrc_rows(PROD_DB, "2018-01-01", "2021-12-31", True).groupby(["ticker", "d"]).w.max().reset_index()
    m = a.merge(b, on=["ticker", "d"], suffixes=("_h", "_p"))
    both = int((m.w_h & m.w_p).sum()); either = int((m.w_h | m.w_p).sum())
    out = {"overlap_bars": len(m), "rate_hist": round(float(m.w_h.mean()) * 100, 2), "rate_prod": round(float(m.w_p.mean()) * 100, 2),
           "jaccard": round(both / max(either, 1), 3), "by_year_hist": m.groupby(m.d.str[:4]).w_h.mean().round(4).to_dict(),
           "by_year_prod": m.groupby(m.d.str[:4]).w_p.mean().round(4).to_dict()}
    print("WRC hist/prod agreement 2018-21", out, flush=True)
    return out


def sh(x, k):
    return np.r_[np.zeros(k, x.dtype), x[:-k]]


def run(args):
    tk, d, o, h, l, c, wr = args
    n = len(c)
    if n < 5:
        return None
    W = compute_wick(pd.DataFrame({"open": o, "high": h, "low": l, "close": c}))
    bull, bear = W.WICK_BULL_PATTERN.to_numpy(bool), W.WICK_BEAR_PATTERN.to_numpy(bool)
    wcu, wcd = W.WICK_BULL_CONFIRM.to_numpy(bool), W.WICK_BEAR_CONFIRM.to_numpy(bool)
    pat = bull | bear
    code = np.where(bull & bear, 3, np.where(bull, 1, np.where(bear, 2, 0)))
    last = pd.Series(np.where(pat, code, np.nan)).ffill().fillna(0).to_numpy().astype(np.int8)   # 1 bull 2 bear 3 both
    pidx = pd.Series(np.where(pat, np.arange(n), np.nan)).ffill().to_numpy()                       # index of the last pattern bar
    # WC on bar t refers to a pattern 1..3 bars back; the pattern bar itself cannot be the WC bar (bars_since >= 1)
    prev_last = sh(last, 1); prev_pidx = np.r_[np.nan, pidx[:-1]]
    hh = np.maximum(h, np.r_[np.nan, h[:-1]]); ll = np.minimum(l, np.r_[np.nan, l[:-1]])
    bu = np.zeros(n, bool); bd = np.zeros(n, bool)
    for k in (1, 2, 3):
        bu |= c > np.r_[np.full(k, np.nan), hh[:-k]]; bd |= c < np.r_[np.full(k, np.nan), ll[:-k]]
    w2 = wick2.compute(o, h, l, c)
    k2 = np.array([x["wk2"] if x else "" for x in w2], object)
    pb = np.where(np.isfinite(prev_pidx), prev_pidx, -1).astype(int)                                # pattern bar of a WC at t
    before = np.where(pb >= 1, pb - 1, 0)
    chain_w2 = (pb >= 1) & (k2[before] == "↑↓")
    wrc4 = wr | sh(wr, 1) | sh(wr, 2) | sh(wr, 3)
    out = pd.DataFrame({"ticker": tk, "d": d,
                        "wcu_dn": wcu & (prev_last == 2), "wcu_up": wcu & (prev_last == 1),
                        "wcd_up": wcd & (prev_last == 1), "wcd_dn": wcd & (prev_last == 2),
                        "bo_up": bu, "wrc": wr, "wrc4": wrc4})
    out["chain"] = out.wcu_dn.to_numpy() & chain_w2
    keep = out[["wcu_dn", "wcu_up", "wcd_up", "wcd_dn", "bo_up", "wrc", "wrc4"]].any(axis=1)
    return out[keep]


if __name__ == "__main__":
    t0 = time.time()
    ag = agreement()
    Wh = wrc_rows(HIST_DB, "2003-01-01", "2021-12-31"); Wp = wrc_rows(PROD_DB, "2022-01-01", "2026-12-31")
    Wd = pd.concat([Wh, Wp])[["ticker", "d"]].drop_duplicates()
    print("WRC rows hist", len(Wh), "prod", len(Wp), f"[{time.time()-t0:.0f}s]", flush=True)
    B = pd.read_parquet(STITCHED, columns=["ticker", "d", "open", "high", "low", "close"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    B["d"] = B.d.astype(str).str[:10]
    key = pd.MultiIndex.from_arrays([B.ticker, B.d])
    B["wrc"] = key.isin(pd.MultiIndex.from_arrays([Wd.ticker, Wd.d]))
    print("frame", len(B), B.ticker.nunique(), "WRC matched", int(B.wrc.sum()), "of", len(Wd),
          f"({100 * B.wrc.sum() / max(len(Wd), 1):.1f} %)", f"[{time.time()-t0:.0f}s]", flush=True)
    jobs = [(tk, g.d.to_numpy(), *(g[k].to_numpy(float) for k in ("open", "high", "low", "close")), g.wrc.to_numpy(bool))
            for tk, g in B.groupby("ticker", sort=False)]
    del B
    parts = []
    with Pool(5) as P:
        for k, df in enumerate(P.imap_unordered(run, jobs, chunksize=16)):
            if df is not None and len(df):
                parts.append(df)
            if k % 4000 == 0:
                print(k, len(jobs), f"[{time.time()-t0:.0f}s]", flush=True)
    F = pd.concat(parts, ignore_index=True)
    F.to_parquet(f"{H}/data/trap.parquet", index=False)
    import json
    json.dump(ag, open(f"{H}/data/wrc_agreement.json", "w"), indent=1)
    cols = [c_ for c_ in F.columns if c_ not in ("ticker", "d")]
    print("rows", len(F), {c_: int(F[c_].sum()) for c_ in cols}, "H2 raw", int((F.wcu_dn & F.wrc4).sum()), f"[{time.time()-t0:.0f}s]", flush=True)
