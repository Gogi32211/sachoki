"""bars.u_sig / bars.dn_sig — U1–U9 / DN1–DN9 (ema_ub.py) written from the DB's own full history.

The nightly delta computes new bars from a 200-bar fetch, which is too short for EMA200, so these two
columns are NOT taken from the delta's bar dicts. They are recomputed here from every stored close of
the ticker (deduped across universes) and written to every universe row of that ticker-date.

  python -m studio.ub_backfill --swap               one-off full history: copy live → staging, fill,
                                                     checkpoint, atomic replace (live backend keeps serving)
  python -m studio.ub_backfill --since 2026-09-01   in-place on STUDIO_DB_PATH (used by _delta_worker
                                                     on its staging copy)
"""
from __future__ import annotations
import os, sys, time, shutil, argparse, logging

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import numpy as np
import pandas as pd

from ema_ub import SPANS, ub_codes
from studio.db import UNIVERSE_PRIORITY_SQL

log = logging.getLogger(__name__)
COLS = ("u_sig", "dn_sig", "u_n", "dn_n", "ub_early")


def fill_ub(conn, since: str | None = None, log_fn=print) -> dict:
    t0 = time.time()
    have = set(conn.execute("DESCRIBE bars").fetchdf()["column_name"])
    for c in COLS:
        if c not in have:
            conn.execute(f"ALTER TABLE bars ADD COLUMN {c} {'VARCHAR' if c.endswith('_sig') else 'SMALLINT'}")
    df = conn.execute(f"""SELECT ticker, CAST(date AS DATE) d, open, close FROM bars WHERE universe <> 'index'
        QUALIFY ROW_NUMBER() OVER (PARTITION BY ticker, date ORDER BY {UNIVERSE_PRIORITY_SQL}) = 1
        ORDER BY ticker, date""").fetchdf()
    g = df.groupby("ticker", sort=False).close
    e = {s: g.transform(lambda x, s=s: x.ewm(span=s, adjust=False).mean()).to_numpy() for s in SPANS}
    tk = df.ticker.to_numpy(); n = len(df)
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]
    pos = np.arange(n) - np.repeat(starts, np.diff(np.r_[starts, n]))
    u, dn, nu, nd, early = ub_codes(df.open.to_numpy(float), df.close.to_numpy(float), e, pos, counts=True)
    out = pd.DataFrame({"ticker": df.ticker, "d": df.d, "u_sig": u, "dn_sig": dn, "u_n": nu, "dn_n": nd,
                        "ub_early": early})
    if since:
        # 2026-10-25: `d` arrives as datetime64 under the current pandas — comparing it to a python date raised
        # "Invalid comparison between dtype=datetime64[us] and date" and the nightly U/DN repair silently skipped.
        out = out[pd.to_datetime(out.d) >= pd.Timestamp(since)]
    conn.register("ub_tmp", out)
    conn.execute("""UPDATE bars SET u_sig = ub_tmp.u_sig, dn_sig = ub_tmp.dn_sig,
                    u_n = ub_tmp.u_n, dn_n = ub_tmp.dn_n, ub_early = ub_tmp.ub_early FROM ub_tmp
                    WHERE bars.ticker = ub_tmp.ticker AND CAST(bars.date AS DATE) = ub_tmp.d""")
    conn.unregister("ub_tmp")
    res = {"rows": len(out), "u": int((out.u_sig != "").sum()), "dn": int((out.dn_sig != "").sum()),
           "since": since, "seconds": round(time.time() - t0, 1)}
    log_fn(f"[ub_backfill] {res}")
    return res


def swap_full() -> dict:
    import duckdb
    from studio.paths import ANALYTICS_DB
    live, staging = ANALYTICS_DB, ANALYTICS_DB + ".ubstaging"
    for p in (staging, staging + ".wal"):
        if os.path.exists(p):
            os.remove(p)
    m0 = os.path.getmtime(live)
    shutil.copy2(live, staging)
    conn = duckdb.connect(staging)
    try:
        res = fill_ub(conn)
        conn.execute("CHECKPOINT")
    finally:
        conn.close()
    if os.path.exists(staging + ".wal"):
        os.remove(staging)
        raise RuntimeError("staging left a .wal — live DB untouched")
    if os.path.getmtime(live) != m0:               # someone wrote the live DB meanwhile → never clobber it
        os.remove(staging)
        raise RuntimeError("live DB changed during the backfill — not swapped, rerun")
    os.replace(staging, live)
    return res


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", default=None)
    ap.add_argument("--swap", action="store_true")
    a = ap.parse_args()
    if a.swap:
        print(swap_full())
    else:
        from studio.db import get_conn
        c = get_conn(read_only=False)
        try:
            print(fill_ub(c, since=a.since)); c.execute("CHECKPOINT")
        finally:
            c.close()
