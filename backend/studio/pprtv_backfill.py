"""bars.pb_pp_rtv — rewrite on the pivot CONFIRMATION bar (lookahead fix, 2026-10-11).

The stored column marked the Williams 3-3 pivot bar itself, which is only knowable 3 bars later;
every historical PP+RTV was therefore a pivot by construction. studio.enricher now emits it at t+3.
This rewrites the whole history the same way, from the stored pivot flags — idempotent, because it
derives the value from is_pivot_high_3 / is_pivot_low_3 and close, never from the old column.

  python -m studio.pprtv_backfill --swap     copy live → staging, rewrite, checkpoint, atomic replace
                                             (the live backend keeps serving; refuses if the live
                                             file changed meanwhile)
"""
from __future__ import annotations
import os, sys, time, shutil, argparse

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import numpy as np
import pandas as pd

LAG = 3


def rewrite(conn, log_fn=print) -> dict:
    t0 = time.time()
    df = conn.execute("""SELECT ticker, universe, date, close,
                                coalesce(CAST(is_pivot_high_3 AS TINYINT),0) ph,
                                coalesce(CAST(is_pivot_low_3 AS TINYINT),0) pl,
                                coalesce(CAST(pb_pp_rtv AS TINYINT),0) oldv
                         FROM bars ORDER BY ticker, universe, date""").fetchdf()
    key = df.ticker + "|" + df.universe
    g = df.groupby(key, sort=False)
    ema20 = g.close.transform(lambda s: s.ewm(span=20, adjust=False).mean())
    near = ((df.close - ema20).abs() / df.close.replace(0, np.nan) < 0.015).fillna(False)
    raw = (((df.ph == 1) | (df.pl == 1)) & near).astype("int8")
    new = raw.groupby(key, sort=False).shift(LAG, fill_value=0).astype("int8")
    same_as_old_raw = int(((raw == 1) & (df.oldv == 1)).sum())
    out = pd.DataFrame({"ticker": df.ticker, "universe": df.universe, "date": df.date, "v": new})
    conn.register("pprtv_tmp", out)
    conn.execute("""UPDATE bars SET pb_pp_rtv = pprtv_tmp.v FROM pprtv_tmp
                    WHERE bars.ticker = pprtv_tmp.ticker AND bars.universe = pprtv_tmp.universe
                      AND bars.date = pprtv_tmp.date""")
    conn.unregister("pprtv_tmp")
    res = {"rows": len(df), "old_ones": int(df.oldv.sum()), "raw_ones": int(raw.sum()),
           "old_matching_raw": same_as_old_raw, "new_ones": int(new.sum()),
           "seconds": round(time.time() - t0, 1)}
    log_fn(f"[pprtv_backfill] {res}")
    return res


def swap_full() -> dict:
    import duckdb
    from studio.paths import ANALYTICS_DB
    live, staging = ANALYTICS_DB, ANALYTICS_DB + ".pprtvstaging"
    for p in (staging, staging + ".wal"):
        if os.path.exists(p):
            os.remove(p)
    m0 = os.path.getmtime(live)
    shutil.copy2(live, staging)
    conn = duckdb.connect(staging)
    try:
        res = rewrite(conn)
        conn.execute("CHECKPOINT")
    finally:
        conn.close()
    if os.path.exists(staging + ".wal"):
        os.remove(staging)
        raise RuntimeError("staging left a .wal — live DB untouched")
    if os.path.getmtime(live) != m0:
        os.remove(staging)
        raise RuntimeError("live DB changed during the rewrite — not swapped, rerun")
    os.replace(staging, live)
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--swap", action="store_true")
    a = ap.parse_args()
    if not a.swap:
        sys.exit("use --swap (staging copy + atomic replace)")
    print(swap_full())
