"""WYCK_TRIG_HIST_V1 features — rebuild the Superchart WYCK triggers (backend/wyckoff_trig_engine.compute_wyckoff_trig, the same
function studio/enricher.py calls) on the rename-stitched 1D frame Book21 uses (2003 → 2026-10-28). Reads OHLCV only, never returns.
Also: (1) parity vs the production store (data/v4_signals.parquet v4_keys tokens wt_lps / wt_evr / wt_valid_tr) on the overlap,
(2) truncation lookahead check (200 random (series, t): compute on bars ≤ t only, compare the flags at t).
Writes data/wt.parquet (frame order: ticker, d sorted) + data/contract.json.
usage (repo root): nice -n 15 backend/.venv/bin/python research_out/wyck_trig_hist_v1/features.py"""
import json, os, sys, time
from multiprocessing import Pool
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
sys.path.insert(0, f"{ROOT}/backend")
import numpy as np, pandas as pd, pyarrow.parquet as pq  # noqa: E401
from wyckoff_trig_engine import compute_wyckoff_trig
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)


def one(args):
    h, l, c, v = args
    df = pd.DataFrame({"high": h, "low": l, "close": c, "volume": v})
    w = compute_wyckoff_trig(df)
    return w.wt_valid_tr.to_numpy(np.int8), w.wt_lps.to_numpy(np.int8), w.wt_evr.to_numpy(np.int8)


if __name__ == "__main__":
    B = pd.read_parquet(STITCHED, columns=["ticker", "sym", "d", "high", "low", "close", "volume"])
    B = B.sort_values(["ticker", "d"]).reset_index(drop=True); n = len(B)
    tk = B.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
    log("frame", n, "series", len(starts))
    hh, ll, cc, vv = (B[x].to_numpy(float) for x in ("high", "low", "close", "volume"))
    jobs = [(hh[s:e], ll[s:e], cc[s:e], vv[s:e]) for s, e in zip(starts, ends)]
    vt = np.zeros(n, np.int8); lp = np.zeros(n, np.int8); ev = np.zeros(n, np.int8)
    with Pool(6) as P:
        for k, (a, b_, c_) in enumerate(P.imap(one, jobs, chunksize=20)):
            s, e = starts[k], ends[k]; vt[s:e] = a; lp[s:e] = b_; ev[s:e] = c_
            if k % 2000 == 0:
                log("series", k)
    bar_no = np.arange(n) - np.repeat(starts, ends - starts)
    W = pd.DataFrame({"ticker": tk, "sym": B.sym.to_numpy(), "d": B.d.to_numpy(), "bar_no": bar_no.astype(np.int32),
                      "valid_tr": vt, "lps": lp, "evr": ev})
    W.to_parquet(f"{H}/data/wt.parquet", index=False)
    log("written", {k: int(W[k].sum()) for k in ("valid_tr", "lps", "evr")})

    # ---- parity vs production (overlap 2021-10-01 .. 2026-10-28) ----
    lo, hi = "2021-10-01", "2026-10-28"
    P_ = []
    for b in pq.ParquetFile(f"{ROOT}/data/v4_signals.parquet").iter_batches(batch_size=500_000, columns=["ticker", "date", "v4_keys"]):
        t = b.to_pandas(); t = t[(t.date >= lo) & (t.date <= hi)]
        ks = t.v4_keys.fillna("")
        P_.append(pd.DataFrame({"sym": t.ticker.to_numpy(), "d": t.date.str[:10].to_numpy(),
                                "p_tr": ks.str.contains(r"\bwt_valid_tr\b").to_numpy(np.int8),
                                "p_lps": ks.str.contains(r"\bwt_lps\b").to_numpy(np.int8),
                                "p_evr": ks.str.contains(r"\bwt_evr\b").to_numpy(np.int8)}))
    Pd = pd.concat(P_, ignore_index=True)
    J = W[(W.d >= lo) & (W.d <= hi) & (W.bar_no >= 150)].merge(Pd, on=["sym", "d"], how="inner")
    par = {"overlap_bars": int(len(J))}
    for a, p in (("valid_tr", "p_tr"), ("lps", "p_lps"), ("evr", "p_evr")):
        x, y = J[a].to_numpy() == 1, J[p].to_numpy() == 1
        par[a] = {"accuracy": round(float((x == y).mean()), 4), "jaccard": round(float((x & y).sum() / max((x | y).sum(), 1)), 4),
                  "recall_of_prod": round(float((x & y).sum() / max(y.sum(), 1)), 4), "precision": round(float((x & y).sum() / max(x.sum(), 1)), 4),
                  "rebuilt": int(x.sum()), "prod": int(y.sum())}
    log("parity", json.dumps(par))

    # ---- truncation lookahead check ----
    rng = np.random.default_rng(20261124); bad = 0; done = 0
    cand = np.flatnonzero((bar_no >= 200) & ((lp == 1) | (ev == 1) | (rng.random(n) < 0.0005)))
    for i in rng.choice(cand, 200, replace=False):
        s = starts[np.searchsorted(starts, i, side="right") - 1]
        a, b_, c_ = one((hh[s:i + 1], ll[s:i + 1], cc[s:i + 1], vv[s:i + 1]))
        done += 1; bad += int((a[-1], b_[-1], c_[-1]) != (vt[i], lp[i], ev[i]))
    trunc = {"checked": done, "mismatch": bad}
    log("truncation", trunc)
    json.dump({"parity": par, "truncation": trunc, "rows": int(n)}, open(f"{H}/data/contract.json", "w"), indent=1)
