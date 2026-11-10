"""studio/seq1w20y.py — 20-year 1W store for the Exact Sequence query (tf='1w20y', 2026-11-10, user "studioshi minda rom 20Y ze
Semezlos 1W taimfreimis Semowmebac").

Source: /Volumes/QUANT_RESEARCH/source_data/hist_1d/weekly/stitched_1w.duckdb (hist_weekly_features.py: weekly bars from the
stitched daily series, hist 1D 2003-09 .. 2021 + prod 1D 2022 ..; t/z/l, vol_bucket, rsi_14, bar_line5, full_suffix, body_wick,
gap_range from the PRODUCTION feature paths; every listed US series incl. delisted). Added here per series with the SAME enricher
functions the Studio DBs use: composite_full_suffix (_compute_suffixes), sig_l1..6 (_l_digit_flags), Williams 3-3 / 5-5 next-pivot
HL/HH labels (_classify_pivots), MFE / MAE over 5 / 10 / 20 weekly bars (importer convention). Forward returns are computed live by
query_exact_sequence (LEAD close 5 / 10 / 20 bars = 5 / 10 / 20 weeks). Universe is ignored (hist rows carry no index membership).
Rebuild: python -m studio.seq1w20y build   (also rebuilt automatically when the source file is newer than the store).
"""
from __future__ import annotations

import os
import sys
import threading
from multiprocessing import Pool

import duckdb
import numpy as np
import pandas as pd

from studio.paths import db_path

SRC = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/weekly/stitched_1w.duckdb"
STORE = db_path("studio_1w_20y.duckdb")
KEEP = (["ticker", "date", "universe", "open", "high", "low", "close", "volume", "t_sig", "z_sig", "l_sig", "vol_bucket", "rsi_14",
         "full_suffix", "composite_full_suffix", "bar_body_wick", "bar_gap_range", "bar_line5"]
        + [f"sig_l{d}" for d in range(1, 7)]
        + [f"{k}_{p}" for p in (3, 5) for k in ("next_pivot_is_hl", "next_pivot_is_hh", "pct_to_next_hl", "pct_to_next_hh",
                                                 "bars_to_next_hl", "bars_to_next_hh")]
        + [f"{m}_{n}d" for n in (5, 10, 20) for m in ("mfe", "mae", "fwd")])
_lock = threading.Lock()


def _one(df: pd.DataFrame) -> pd.DataFrame:
    from studio.enricher import _compute_suffixes, _l_digit_flags, _classify_pivots
    df = df.sort_values("date").reset_index(drop=True)
    keep_fs = df["full_suffix"].copy()
    df = _compute_suffixes(df)
    df["full_suffix"] = keep_fs.where(keep_fs.notna(), df["full_suffix"])   # keep the production weekly full_suffix
    df = _l_digit_flags(df)
    df = _classify_pivots(df, pivot_lr=3, suffix="3")
    df = _classify_pivots(df, pivot_lr=5, suffix="5")
    h, l, c = df["high"].to_numpy(float), df["low"].to_numpy(float), df["close"].to_numpy(float)
    for n in (5, 10, 20):
        fh = pd.Series(h[::-1]).rolling(n, min_periods=1).max().to_numpy()[::-1]   # max(high[i .. i+n-1])
        fl = pd.Series(l[::-1]).rolling(n, min_periods=1).min().to_numpy()[::-1]
        nh = np.r_[fh[1:], np.nan]; nl = np.r_[fl[1:], np.nan]                     # → max(high[i+1 .. i+n])
        df[f"mfe_{n}d"] = (nh / c - 1) * 100; df[f"mae_{n}d"] = (nl / c - 1) * 100
        df[f"fwd_{n}d"] = (np.r_[c[n:], np.full(n, np.nan)] / c - 1) * 100                 # selected by the query, replaced by its live LEAD
    for k in KEEP:
        if k not in df.columns:
            df[k] = None
    return df[KEEP]


def _work(args):
    tks = args
    c = duckdb.connect(SRC, read_only=True)
    try:
        q = "SELECT * FROM bars WHERE ticker IN (" + ",".join("'" + t.replace("'", "''") + "'" for t in tks) + ") ORDER BY ticker, date"
        D = c.execute(q).fetchdf()
    finally:
        c.close()
    D["date"] = pd.to_datetime(D["date"]).dt.date                                     # DATE, as the production Studio DBs
    out = [_one(g.copy()) for _, g in D.groupby("ticker", sort=False) if len(g) >= 12]
    return pd.concat(out) if out else None


def build(workers: int = 4) -> None:
    from studio.mount_guard import require_for_path
    require_for_path(STORE, "build 20-year 1W exact-sequence store")
    c = duckdb.connect(SRC, read_only=True)
    tks = [r[0] for r in c.execute("SELECT DISTINCT ticker FROM bars ORDER BY 1").fetchall()]; c.close()
    chunks = [tks[i:i + 200] for i in range(0, len(tks), 200)]
    tmpdir = STORE + ".parts"; os.makedirs(tmpdir, exist_ok=True)
    with Pool(workers) as p:
        for i, part in enumerate(p.imap(_work, chunks)):
            if part is not None:
                part.to_parquet(f"{tmpdir}/p{i:04d}.parquet", index=False)
            print(f"  chunk {i + 1}/{len(chunks)}", flush=True)
    tmp = STORE + ".tmp"
    if os.path.exists(tmp):
        os.remove(tmp)
    d = duckdb.connect(tmp)
    try:
        d.execute(f"CREATE TABLE bars AS SELECT * FROM read_parquet('{tmpdir}/*.parquet') ORDER BY ticker, date")
        d.execute("CHECKPOINT")
    finally:
        d.close()
    os.replace(tmp, STORE)
    for f in os.listdir(tmpdir):
        os.remove(os.path.join(tmpdir, f))
    os.rmdir(tmpdir)


def connect() -> duckdb.DuckDBPyConnection:
    """Read-only connection to the 20-year 1W store; (re)builds it when missing or older than the weekly source."""
    with _lock:
        if not os.path.exists(STORE) or os.path.getmtime(STORE) < os.path.getmtime(SRC):
            build()
    return duckdb.connect(STORE, read_only=True)


if __name__ == "__main__":
    if sys.argv[1:2] == ["build"]:
        build(int(sys.argv[2]) if len(sys.argv) > 2 else 4)
        c = duckdb.connect(STORE, read_only=True)
        print(c.execute("SELECT MIN(date), MAX(date), COUNT(*), COUNT(DISTINCT ticker) FROM bars").fetchone())
