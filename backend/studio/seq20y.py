"""studio/seq20y.py — 20-year 1D store for the Exact Sequence query (tf='20y').

The hist DB (2003-09 → 2021-12, every listed US stock incl. delisted, same enriched `bars`
schema) and the live analytics DB (2018 → today, index members) are joined by the protocol
convention: hist ≤ 2021 + prod ≥ 2022, one row per (ticker, date).

Querying the two DBs live through ATTACH takes 80-100 s (LAG windows over 23 M rows read
across two files), so only the columns query_exact_sequence reads are materialised into one
slim, (ticker, date)-sorted file — ~20 s per query. The hist half never changes; the prod
half is refreshed whenever the analytics DB has a newer bar than the store (~10 s rebuild).

Caveats the caller should surface: lines 10/11 (TURN%) and the 🎯 target band come from
parquet stores that start 2021-06/07, so on this store they only cover 2021+ (both are joined
in at build time so the four query passes do not each re-join 23 M rows); next-pivot
labels of the last few weeks of 2021 were computed inside the hist DB and are right-censored.
"""
from __future__ import annotations

import os
import threading

import duckdb

from studio.paths import ANALYTICS_DB, db_path

HIST_DB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"
STORE = db_path("studio_1d_20y.duckdb")
SEAM = "2022-01-01"
_TP = os.path.join(os.path.dirname(ANALYTICS_DB), "turn_pct.parquet")       # 🔄 TURN% lines 10/11
_SO = os.path.join(os.path.dirname(ANALYTICS_DB), "seq_outcomes.parquet")   # 🎯 target band

_PD = ("p2", "p3", "p50", "p55", "p66", "p89", "d2", "d3", "d50", "d55", "d66", "d89")
COLS = (["ticker", "date", "universe", "close", "t_sig", "z_sig", "l_sig",
         "composite_full_suffix", "full_suffix", "bar_body_wick", "bar_gap_range", "bar_line5",
         "vol_bucket", "rsi_14", "u_sig", "dn_sig"]
        + [f"sig_l{d}" for d in range(1, 7)] + [f"sig_{c}" for c in _PD]
        + [f"{k}_{p}" for p in (3, 5) for k in ("next_pivot_is_hl", "next_pivot_is_hh",
                                                 "pct_to_next_hl", "pct_to_next_hh",
                                                 "bars_to_next_hl", "bars_to_next_hh")]
        + ["fwd_5d", "fwd_10d", "fwd_20d", "mfe_20d", "mae_20d",
           "mfe_5d", "mae_5d", "mfe_10d", "mae_10d"])
_PRIO = ("CASE universe WHEN 'sp500' THEN 1 WHEN 'nasdaq' THEN 2 "
         "WHEN 'russell2k' THEN 3 ELSE 9 END")

_lock = threading.Lock()


def _prod_max_date():
    c = duckdb.connect(ANALYTICS_DB, read_only=True)
    try:
        return c.execute("SELECT MAX(date) FROM bars").fetchone()[0]
    finally:
        c.close()


def _store_max_date():
    if not os.path.exists(STORE):
        return None
    c = duckdb.connect(STORE, read_only=True)
    try:
        return c.execute("SELECT MAX(date) FROM bars").fetchone()[0]
    except Exception:
        return None
    finally:
        c.close()


def _build() -> None:
    from studio.mount_guard import require_for_path
    require_for_path(STORE, "build 20-year exact-sequence store")
    if not os.path.exists(HIST_DB):
        raise FileNotFoundError(f"hist DB missing: {HIST_DB}")
    tmp = STORE + ".tmp"
    if os.path.exists(tmp):
        os.remove(tmp)
    sel = ", ".join(COLS)
    c = duckdb.connect(tmp)
    try:
        c.execute(f"ATTACH '{HIST_DB}' AS h (READ_ONLY)")
        c.execute(f"ATTACH '{ANALYTICS_DB}' AS p (READ_ONLY)")
        c.execute(f"""
            CREATE TABLE bars AS
            WITH b AS (
              (SELECT {sel} FROM h.bars WHERE date < '{SEAM}' AND universe <> 'index'
               QUALIFY ROW_NUMBER() OVER (PARTITION BY ticker, date ORDER BY universe) = 1)
              UNION ALL BY NAME
              (SELECT {sel} FROM p.bars WHERE date >= '{SEAM}'
               QUALIFY ROW_NUMBER() OVER (PARTITION BY ticker, date ORDER BY {_PRIO}) = 1)
            )
            SELECT b.*, tp.turn_pct, tp.turn_plus, so.book_adj, so.bar_hit, so.bar_adj
            FROM b
            LEFT JOIN read_parquet('{_TP}') tp ON tp.ticker = b.ticker AND tp.date = CAST(b.date AS DATE)
            LEFT JOIN read_parquet('{_SO}') so ON so.ticker = b.ticker AND so.date = CAST(b.date AS DATE)
            ORDER BY b.ticker, b.date""")
        c.execute("DETACH h")
        c.execute("DETACH p")
        c.execute("CHECKPOINT")
    finally:
        c.close()
    os.replace(tmp, STORE)


def connect() -> duckdb.DuckDBPyConnection:
    """Read-only connection to the 20-year store; (re)builds it first if prod has newer bars."""
    with _lock:
        have = _store_max_date()
        if have is None or have < _prod_max_date():
            _build()
    return duckdb.connect(STORE, read_only=True)
