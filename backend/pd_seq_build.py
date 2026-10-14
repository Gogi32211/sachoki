"""DU/PU/PUP/PUU/DUU/DUP history store → data/pd_seq.parquet (nightly, after the TURN% store).

Same backend/pd_seq.py::compute as the Superchart (which runs it live per ticker), for the whole
universe and history, so the Ultra rows and the CSV can carry the codes for the latest bar.
Columns: ticker, date, pd_bull ("PU PUP PUU" subset, space-joined), pd_bear ("DU DUU DUP").
Read-only inputs, atomic replace, ~2 min.
"""
from __future__ import annotations

import os
import sys
import time

import duckdb
import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE); os.chdir(HERE)
ROOT = os.path.dirname(HERE); OUT = os.path.join(ROOT, "data", "pd_seq.parquet")
from studio.paths import db_path                       # noqa: E402
from studio.db import UNIVERSE_PRIORITY_SQL as U       # noqa: E402
import pd_seq                                          # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)


def main() -> None:
    con = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    D = con.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, close c FROM bars WHERE universe<>'index'
        QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date""").fetchdf()
    con.close(); log("db rows", len(D))
    tk = D.ticker.to_numpy(); n = len(D)
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
    o = D.o.to_numpy(float); c = D.c.to_numpy(float)
    bull = np.empty(n, dtype=object); bear = np.empty(n, dtype=object)
    for s, e in zip(starts, ends):
        f = pd_seq.compute(o[s:e], c[s:e])
        bl = [" ".join(k for k in pd_seq.BULL if f[k][i]) for i in range(e - s)]
        br = [" ".join(k for k in pd_seq.BEAR if f[k][i]) for i in range(e - s)]
        bull[s:e] = bl; bear[s:e] = br
    out = pd.DataFrame({"ticker": tk, "date": D.d.to_numpy(), "pd_bull": bull, "pd_bear": bear})
    tmp = OUT + ".tmp"; out.to_parquet(tmp, index=False); os.replace(tmp, OUT)
    cnt = {k: int(out.pd_bull.str.contains(k).sum()) for k in pd_seq.BULL} | {k: int(out.pd_bear.str.contains(k).sum()) for k in pd_seq.BEAR}
    log("saved", len(out), "→", OUT, "| fires:", cnt)


if __name__ == "__main__":
    main()
