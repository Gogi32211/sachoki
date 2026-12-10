"""
studio/sort_intraday.py — weekly re-order of the intraday stores (studio_4h / 1h / 15m.duckdb) by (ticker, date, universe).

WHY (2026-12-10, user "ki, 3 da 4 gaakete"): after studio_analytics was re-ordered, a Superchart ticker switch still read
1.0-1.7 GB from the USB SSD, mostly from these files. The nightly writer (update_intraday_db.py) deletes + re-inserts an
overlap window IN PLACE, so every day lands in mixed row groups: ODFL sat in 16 / 36 / 72 row groups of 4h / 1h / 15m
(418 columns each).

HOW — the same pattern as the nightly 1D swap, per file:
  1. copy live → <file>.sortswap          (the backend keeps reading the live file)
  2. in the copy, ONE transaction: CREATE TABLE bars__sorted with the ORIGINAL DDL (PRIMARY KEY, NOT NULL kept),
     INSERT … SELECT * ORDER BY ticker, date, universe, compare rows / columns / sum(hash(row)) with the original,
     DROP the original, RENAME, re-create every index of the table from its own SQL; any difference → ROLLBACK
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


def sort_table(con, table: str = "bars", order: str = ORDER, memory_limit: str = "5GB", threads: int = 6,
               temp_dir: str | None = None) -> dict:
    """Re-order `table` in place keeping its exact DDL, constraints and indexes (one transaction, verified)."""
    t0 = time.time()
    con.execute(f"SET memory_limit='{memory_limit}'"); con.execute(f"SET threads={int(threads)}")
    con.execute("SET preserve_insertion_order = true")
    if temp_dir:
        os.makedirs(temp_dir, exist_ok=True); con.execute(f"SET temp_directory='{temp_dir}'")
    ddl = con.execute("SELECT sql FROM duckdb_tables() WHERE table_name = ?", [table]).fetchone()[0]
    idx = [r[0] for r in con.execute("SELECT sql FROM duckdb_indexes() WHERE table_name = ?", [table]).fetchall()]
    tmp = f"{table}__sorted"
    ddl_tmp, k = re.subn(rf"^CREATE TABLE {re.escape(table)}\s*\(", f"CREATE TABLE {tmp}(", ddl.strip())
    if k != 1:
        raise RuntimeError(f"unexpected DDL head: {ddl[:80]}")
    n0, h0 = _fp(con, table); c0 = _cols(con, table); k0 = _cons(con, table)
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute(f"DROP TABLE IF EXISTS {tmp}")
        con.execute(ddl_tmp)
        con.execute(f"INSERT INTO {tmp} SELECT * FROM {table} ORDER BY {order}")
        n1, h1 = _fp(con, tmp); c1 = _cols(con, tmp); k1 = _cons(con, tmp)
        if (n1, h1) != (n0, h0) or c1 != c0 or k1 != k0:
            raise RuntimeError(f"sorted copy differs: rows {n0}→{n1}, fingerprint {h0 == h1}, columns {c0 == c1}, constraints {k0 == k1}")
        con.execute(f"DROP TABLE {table}")
        con.execute(f"ALTER TABLE {tmp} RENAME TO {table}")
        for s in idx:
            con.execute(s)
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    after = sorted(r[0] for r in con.execute("SELECT sql FROM duckdb_indexes() WHERE table_name = ?", [table]).fetchall())
    if after != sorted(idx):
        raise RuntimeError(f"indexes differ after the swap: {idx} → {after}")
    return {"table": table, "rows": int(n0), "columns": len(c0), "indexes": len(idx), "seconds": round(time.time() - t0, 1)}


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
        res = sort_table(con, temp_dir=os.path.join(os.path.dirname(live), "sort_tmp"))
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
