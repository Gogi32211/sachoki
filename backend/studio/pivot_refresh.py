"""Re-derive the Williams pivot/swing columns (and PP+RTV, which is built on them) over a DB's whole history.

WHY (2026-10-11 lookahead/staleness audit): a 3-3 / 5-5 pivot is only known 3 / 5 bars after the bar, but the
intraday/weekly writer re-writes just its overlap window. On 1w that window (3 days) was shorter than one
confirmation, so every weekly pivot was frozen at insert time as "no pivot": the 1w DB had none after
2026-05-17, and PP+RTV (now emitted at pivot + 3) could never fire there. update_intraday_db now re-writes the
last 5 weekly bars each run; this repairs the history once.

  python -m studio.pivot_refresh --swap --tf 1w

Columns written: everything studio.enricher._classify_pivots produces for suffix 3 and 5, plus the
_compute_prebreak_extra outputs (pb_pp_rtv / pb_fly_cd_c / pb_lvbo / pb_follow_confirm). Staging copy +
atomic replace, refused if the live file changed meanwhile.
"""
from __future__ import annotations
import os, sys, time, shutil, argparse

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import numpy as np
import pandas as pd


def refresh(conn, log_fn=print) -> dict:
    from studio.enricher import _classify_pivots, _compute_prebreak_extra
    t0 = time.time()
    have = {r[0] for r in conn.execute("DESCRIBE bars").fetchall()}
    extra = [c for c in ("l_sig", "t_sig", "prebreak_prime") if c in have]
    df = conn.execute(f"""SELECT id, ticker, universe, date, open, high, low, close, volume
                          {''.join(', ' + c for c in extra)}
                          FROM bars ORDER BY ticker, universe, date""").fetchdf()
    parts, cols_out = [], None
    for _, g in df.groupby(["ticker", "universe"], sort=False):
        g = g.reset_index(drop=True)
        if len(g) < 2:
            continue
        g = _classify_pivots(g, pivot_lr=3, suffix="3")
        g = _classify_pivots(g, pivot_lr=5, suffix="5")
        g = _compute_prebreak_extra(g)
        if cols_out is None:
            base = set(df.columns)
            cols_out = [c for c in g.columns if c not in base and c in have]
        parts.append(g[["id"] + cols_out])
    out = pd.concat(parts, ignore_index=True)
    for c in cols_out:
        if out[c].dtype == object:
            out[c] = out[c].astype(str).replace({"nan": None, "None": None})
    before = conn.execute("SELECT count(*) FROM bars WHERE coalesce(is_pivot_high_3,0)+coalesce(is_pivot_low_3,0)>0").fetchone()[0]
    conn.register("piv_tmp", out)
    sets = ", ".join(f'"{c}" = piv_tmp."{c}"' for c in cols_out)
    conn.execute(f"UPDATE bars SET {sets} FROM piv_tmp WHERE bars.id = piv_tmp.id")
    conn.unregister("piv_tmp")
    after = conn.execute("SELECT count(*), max(CASE WHEN coalesce(is_pivot_high_3,0)+coalesce(is_pivot_low_3,0)>0 "
                         "THEN CAST(date AS DATE) END) FROM bars WHERE coalesce(is_pivot_high_3,0)+coalesce(is_pivot_low_3,0)>0").fetchone()
    res = {"rows": len(out), "columns": cols_out, "pivot_rows_before": int(before), "pivot_rows_after": int(after[0]),
           "last_pivot": str(after[1]), "seconds": round(time.time() - t0, 1)}
    log_fn(f"[pivot_refresh] {res}")
    return res


def swap_full(tf: str) -> dict:
    import duckdb
    from studio.db import tf_db_path
    live = tf_db_path(tf)
    staging = live + ".pivstaging"
    for p in (staging, staging + ".wal"):
        if os.path.exists(p):
            os.remove(p)
    m0 = os.path.getmtime(live)
    shutil.copy2(live, staging)
    conn = duckdb.connect(staging)
    try:
        res = refresh(conn)
        conn.execute("CHECKPOINT")
    finally:
        conn.close()
    if os.path.exists(staging + ".wal"):
        os.remove(staging)
        raise RuntimeError("staging left a .wal — live DB untouched")
    if os.path.getmtime(live) != m0:
        os.remove(staging)
        raise RuntimeError("live DB changed during the refresh — not swapped, rerun")
    os.replace(staging, live)
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--swap", action="store_true")
    ap.add_argument("--tf", default="1w", choices=["1w", "4h", "1h"])
    a = ap.parse_args()
    if not a.swap:
        sys.exit("use --swap (staging copy + atomic replace)")
    print(swap_full(a.tf))
