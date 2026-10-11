"""bars.pb_pp_rtv — rewrite on the pivot CONFIRMATION bar (lookahead fix, 2026-10-11).

The stored column marked the Williams 3-3 pivot bar itself, which is only knowable 3 bars later;
every historical PP+RTV was therefore a pivot by construction. studio.enricher now emits it at t+3.
This rewrites the whole history the same way, from the stored pivot flags — idempotent, because it
derives the value from is_pivot_high_3 / is_pivot_low_3 and close, never from the old column.

  python -m studio.pprtv_backfill --swap               1d analytics DB (recomputed from pivots + close)
  python -m studio.pprtv_backfill --swap --tf 1h       intraday / weekly DBs: the stored column is shifted
                                                       3 bars with LAG() in SQL (93M rows on 15m — too big
                                                       for a pandas EMA pass). Guarded: runs only while the
                                                       column still carries the lookahead signature (>= 99 %
                                                       of PP+RTV bars are pivot bars), so it can never
                                                       double-shift.
  Both: copy live → staging, rewrite, checkpoint, atomic replace (the live backend keeps serving;
  refuses if the live file changed meanwhile).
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


def rewrite_by_lag(conn, log_fn=print) -> dict:
    t0 = time.time()
    n1, sig = conn.execute("""SELECT sum(CAST(pb_pp_rtv AS INT)),
        avg(CASE WHEN pb_pp_rtv = 1 THEN CAST(coalesce(is_pivot_high_3,0) + coalesce(is_pivot_low_3,0) > 0 AS INT) END)
        FROM bars""").fetchone()
    if not n1 or sig is None or sig < 0.99:
        raise RuntimeError(f"no lookahead signature (pivot share {sig}) — already fixed? refusing to shift again")
    conn.execute(f"""CREATE TEMP TABLE pprtv_new AS
        SELECT ticker, universe, date,
               CAST(coalesce(lag(CAST(pb_pp_rtv AS TINYINT), {LAG}) OVER (PARTITION BY ticker, universe ORDER BY date), 0) AS TINYINT) v
        FROM bars""")
    conn.execute("""UPDATE bars SET pb_pp_rtv = pprtv_new.v FROM pprtv_new
                    WHERE bars.ticker = pprtv_new.ticker AND bars.universe = pprtv_new.universe
                      AND bars.date = pprtv_new.date""")
    after = conn.execute("""SELECT sum(CAST(pb_pp_rtv AS INT)),
        avg(CASE WHEN pb_pp_rtv = 1 THEN CAST(coalesce(is_pivot_high_3,0) + coalesce(is_pivot_low_3,0) > 0 AS INT) END)
        FROM bars""").fetchone()
    res = {"before_ones": int(n1), "before_pivot_share": round(sig, 4), "after_ones": int(after[0] or 0),
           "after_pivot_share": round(after[1], 4) if after[1] is not None else None,
           "seconds": round(time.time() - t0, 1)}
    log_fn(f"[pprtv_backfill lag] {res}")
    return res


def swap_full(tf: str = "1d") -> dict:
    import duckdb
    from studio.paths import ANALYTICS_DB
    if tf == "1d":
        live = ANALYTICS_DB
    else:
        from studio.db import tf_db_path
        live = tf_db_path(tf)
    staging = live + ".pprtvstaging"
    for p in (staging, staging + ".wal"):
        if os.path.exists(p):
            os.remove(p)
    m0 = os.path.getmtime(live)
    shutil.copy2(live, staging)
    conn = duckdb.connect(staging)
    try:
        res = rewrite(conn) if tf == "1d" else rewrite_by_lag(conn)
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
    ap.add_argument("--tf", default="1d", choices=["1d", "1w", "4h", "1h", "15m"])
    a = ap.parse_args()
    if not a.swap:
        sys.exit("use --swap (staging copy + atomic replace)")
    print(swap_full(a.tf))
