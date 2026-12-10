"""
studio/sort_intraday.py — weekly re-order of the intraday stores (studio_4h / 1h / 15m.duckdb) by (ticker, date, universe).

WHY (2026-12-10, user "ki, 3 da 4 gaakete"): after studio_analytics was re-ordered, a Superchart ticker switch still read
1.0-1.7 GB from the USB SSD, mostly from these files. The nightly writer (update_intraday_db.py) deletes + re-inserts an
overlap window IN PLACE, so every day lands in mixed row groups: ODFL sat in 16 / 36 / 72 row groups of 4h / 1h / 15m
(418 columns each).

HOW — the same pattern as the nightly 1D swap, per file:
  1. copy live → <file>.sortswap          (the backend keeps reading the live file)
  2. in the copy: CREATE TABLE bars__sorted AS SELECT * … ORDER BY ticker, date, universe; add back NOT NULL and the
     PRIMARY KEY (one bulk build), compare rows / columns (+ nullability) / constraints / sum(hash(row)) with the original,
     DROP the original, RENAME, re-create every index from its own SQL; any difference → the copy is deleted
  3. CHECKPOINT; abort if the copy left a .wal
  4. abort if the live file changed meanwhile (mtime / size / a .wal) — the live file is never written by this script
  5. os.replace(copy → live)
Runs weekly from update_all.sh (Saturday, after the night's writers, under its lock), heavy → nice + taskpolicy.
  python -m studio.sort_intraday [4h 1h 15m] [--test-copy]     (--test-copy: sort a copy, verify, keep it, no swap)
"""
from __future__ import annotations

import os
import re
import shutil
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
ORDER = "ticker, date, universe"


def _fp(con, table):
    return con.execute(f"SELECT count(*), sum(hash(t)) FROM {table} t").fetchone()


def _cols(con, table):
    return con.execute("SELECT column_name, data_type, is_nullable FROM duckdb_columns() WHERE table_name = ? ORDER BY column_index",
                       [table]).fetchall()


def _cons(con, table):
    return sorted(r[0] for r in con.execute("SELECT constraint_text FROM duckdb_constraints() WHERE table_name = ?", [table]).fetchall())


def sort_table(con, table: str = "bars", order: str = ORDER, memory_limit: str = "5GB", threads: int = 4,
               temp_dir: str | None = None) -> dict:
    """Re-order `table` keeping its exact columns, constraints and indexes (verified). Runs on a COPY of the live file
    (sort_file) — that copy, not a transaction, is the safety net: on any failure it is deleted and the live file is untouched.
    The ordered table is built WITHOUT constraints (CREATE TABLE AS … ORDER BY: a sort that spills to disk), then NOT NULL and
    the PRIMARY KEY are added in one bulk build (ALTER TABLE) and the other indexes re-created from their own SQL. Inserting
    row by row into a table that already has its PRIMARY KEY grew the key index in memory and ran out of it on 1h / 15m
    (2026-12-10; 4h with 7.7 M rows had fitted)."""
    t0 = time.time()
    con.execute(f"SET memory_limit='{memory_limit}'"); con.execute(f"SET threads={int(threads)}")
    con.execute("SET preserve_insertion_order = true")
    if temp_dir:
        os.makedirs(temp_dir, exist_ok=True); con.execute(f"SET temp_directory='{temp_dir}'")
    idx = [r[0] for r in con.execute("SELECT sql FROM duckdb_indexes() WHERE table_name = ?", [table]).fetchall()]
    cons = con.execute("SELECT constraint_type, constraint_column_names FROM duckdb_constraints() WHERE table_name = ?", [table]).fetchall()
    known = {"PRIMARY KEY", "NOT NULL"}
    if any(t not in known for t, _ in cons):
        raise RuntimeError(f"constraint types this script does not rebuild: {sorted({t for t, _ in cons} - known)}")
    nn = [c[0] for t, c in cons if t == "NOT NULL"]
    pk = [c for t, c in cons if t == "PRIMARY KEY"]
    tmp = f"{table}__sorted"
    n0, h0 = _fp(con, table); c0 = _cols(con, table); k0 = _cons(con, table)
    con.execute(f"DROP TABLE IF EXISTS {tmp}")
    con.execute(f"CREATE TABLE {tmp} AS SELECT * FROM {table} ORDER BY {order}")
    t_sort = time.time() - t0
    for col in nn:
        con.execute(f'ALTER TABLE {tmp} ALTER COLUMN "{col}" SET NOT NULL')
    for cols in pk:
        con.execute(f"ALTER TABLE {tmp} ADD PRIMARY KEY ({', '.join(chr(34) + x + chr(34) for x in cols)})")
    n1, h1 = _fp(con, tmp); c1 = _cols(con, tmp); k1 = _cons(con, tmp)
    if (n1, h1) != (n0, h0) or c1 != c0 or k1 != k0:
        raise RuntimeError(f"sorted copy differs: rows {n0}→{n1}, fingerprint {h0 == h1}, columns {c0 == c1}, constraints {k0} → {k1}")
    con.execute(f"DROP TABLE {table}")
    con.execute(f"ALTER TABLE {tmp} RENAME TO {table}")
    for s in idx:
        con.execute(s)
    after = sorted(r[0] for r in con.execute("SELECT sql FROM duckdb_indexes() WHERE table_name = ?", [table]).fetchall())
    if after != sorted(idx) or _cons(con, table) != k0:
        raise RuntimeError(f"indexes / constraints differ after the swap: {idx} → {after}")
    return {"table": table, "rows": int(n0), "columns": len(c0), "indexes": len(idx), "sort_s": round(t_sort, 1),
            "seconds": round(time.time() - t0, 1)}


def sort_file(live: str, test_copy: bool = False) -> dict:
    import duckdb
    t0 = time.time()
    if os.path.exists(live + ".wal"):
        raise RuntimeError(f"{live} has a .wal — not touching it")
    st0 = os.stat(live)
    tmp = live + (".sorttest" if test_copy else ".sortswap")
    for p in (tmp, tmp + ".wal"):
        if os.path.exists(p):
            os.remove(p)
    shutil.copy2(live, tmp)
    copied = time.time() - t0
    con = duckdb.connect(tmp)
    try:
        big = os.path.basename(live).startswith("studio_15m")   # 97 M rows: the PRIMARY KEY build ran out of 5 GB (2026-12-10)
        res = sort_table(con, memory_limit="8GB" if big else "5GB", threads=2 if big else 4,
                         temp_dir=os.path.join(os.path.dirname(live), "sort_tmp"))
        con.execute("CHECKPOINT")
    except Exception:
        con.close(); os.remove(tmp)
        raise
    con.close()
    if os.path.exists(tmp + ".wal"):
        os.remove(tmp); raise RuntimeError("sorted copy left a .wal — live untouched")
    res.update(copy_s=round(copied, 1), size_gb=round(os.path.getsize(tmp) / 1e9, 2), live_gb=round(st0.st_size / 1e9, 2))
    if test_copy:
        res["kept"] = tmp
        return res
    st1 = os.stat(live)
    if (st1.st_mtime, st1.st_size) != (st0.st_mtime, st0.st_size) or os.path.exists(live + ".wal"):
        os.remove(tmp); raise RuntimeError("live file changed during the sort — aborted, live untouched")
    os.replace(tmp, live)
    res["swapped_s"] = round(time.time() - t0, 1)
    return res


if __name__ == "__main__":
    from studio.paths import db_path
    args = [a for a in sys.argv[1:] if not a.startswith("--")] or ["4h", "1h", "15m"]
    test = "--test-copy" in sys.argv
    for tf in args:
        try:
            print(f"intraday re-order {tf}:", sort_file(db_path(f"studio_{tf}.duckdb"), test_copy=test), flush=True)
        except Exception as e:
            print(f"intraday re-order {tf}: SKIPPED — {e}", flush=True)
