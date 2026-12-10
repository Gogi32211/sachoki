"""
studio/sort_bars.py — keep the 1D `bars` table physically ordered by (ticker, date, universe).

WHY (2026-12-10, user "ki, 1 da 2 gaakete axla"): the table was last ordered on 2026-05-22; every nightly append since then
lands in mixed row groups that hold all ~6,000 tickers. One ticker then lives in 14-16 row groups of 444 columns (~70 MB
each), so a Superchart ticker switch read 2-4 GB from the USB SSD (bar_signals 2.0 GB, studio/bars 1.6 GB) and took ~6-7 s.
Ordered, a ticker sits in 1-2 row groups: SELECT * of one ticker 0.13-1.5 s / 8-878 MB → 0.04-0.11 s / 27-45 MB.

Runs at the end of studio/_delta_worker.py on the STAGING copy (before its final CHECKPOINT and the parent's atomic swap),
so the live backend never sees a half-sorted table. Exact: in ONE transaction the ordered copy is built, its row count,
column list/types and an order-free fingerprint of every row (sum of hash over all 444 columns) are compared with the
original, and only then the original is dropped and the copy renamed — any difference or error rolls back (the staging DB
is left exactly as it was and the night continues unsorted). `bars` has no index / constraint / default (checked
2026-12-10), so CREATE TABLE AS keeps everything it has. STUDIO_SORT_BARS=0 switches it off.

  python -m studio.sort_bars <db.duckdb>        # one-off / test on a copy
"""
from __future__ import annotations

import os
import sys
import time

ORDER = "ticker, date, universe"


def _fingerprint(con, table: str):
    return con.execute(f"SELECT count(*), sum(hash(t)) FROM {table} t").fetchone()


def _columns(con, table: str):
    return con.execute("SELECT column_name, data_type FROM duckdb_columns() WHERE table_name = ? ORDER BY column_index",
                       [table]).fetchall()


def sort_bars(con, memory_limit: str = "4GB", threads: int = 6, temp_dir: str | None = None) -> dict:
    """Reorder `bars` in place (transactional, verified). → stats dict; raises on a failed check (after ROLLBACK)."""
    t0 = time.time()
    con.execute(f"SET memory_limit='{memory_limit}'")
    con.execute(f"SET threads={int(threads)}")
    if temp_dir:
        os.makedirs(temp_dir, exist_ok=True)
        con.execute(f"SET temp_directory='{temp_dir}'")
    con.execute("SET preserve_insertion_order = true")
    n0, h0 = _fingerprint(con, "bars"); c0 = _columns(con, "bars")
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute("DROP TABLE IF EXISTS bars__sorted")
        con.execute(f"CREATE TABLE bars__sorted AS SELECT * FROM bars ORDER BY {ORDER}")
        n1, h1 = _fingerprint(con, "bars__sorted"); c1 = _columns(con, "bars__sorted")
        if (n1, h1) != (n0, h0) or c1 != c0:
            raise RuntimeError(f"sorted copy differs: rows {n0}→{n1}, fingerprint equal {h0 == h1}, columns equal {c0 == c1}")
        con.execute("DROP TABLE bars")
        con.execute("ALTER TABLE bars__sorted RENAME TO bars")
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    return {"rows": int(n0), "columns": len(c0), "seconds": round(time.time() - t0, 1), "order": ORDER}


if __name__ == "__main__":
    import duckdb
    path = sys.argv[1]
    con = duckdb.connect(path)
    try:
        res = sort_bars(con, temp_dir=os.path.join(os.path.dirname(os.path.abspath(path)), "sort_tmp"))
        con.execute("CHECKPOINT")
    finally:
        con.close()
    print(res)
