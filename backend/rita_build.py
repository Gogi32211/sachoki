"""🅡 RITA history store → data/rita_signals.parquet (nightly, after the P/D sequence store).

Same backend/rita.py::compute as the Superchart (which runs it live per ticker), for the whole universe and history,
so the Ultra rows / filters, the screener CSV and the RITA study read one source.
Columns: ticker, date, rita (space-joined codes; only days with at least one code are stored).
Daily bars deduped by universe priority; 4H / 1H read in ticker chunks. Read-only inputs, atomic replace.
"""
from __future__ import annotations

import os
import sys
import time

import duckdb
import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE); os.chdir(HERE)
ROOT = os.path.dirname(HERE); OUT = os.path.join(ROOT, "data", "rita_signals.parquet")
from studio.paths import db_path                         # noqa: E402
from studio.db import UNIVERSE_PRIORITY_SQL as U, tf_db_path   # noqa: E402
import rita                                              # noqa: E402

t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
CHUNK = 250


def _intraday(tf: str, tickers: list) -> dict:
    try:
        c = duckdb.connect(tf_db_path(tf), read_only=True)
    except Exception:
        return {}
    ph = ", ".join("?" * len(tickers))
    X = c.execute(f"""SELECT ticker, CAST(date AS VARCHAR) ts, open o, high h, low l, close c FROM bars WHERE ticker IN ({ph})
                      QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1 ORDER BY ticker, date""",
                  tickers).fetchdf()
    c.close()
    out = {}
    for t, g in X.groupby("ticker", sort=False):
        out[t] = {"d": g.ts.str[:10].to_numpy(), "o": g.o.to_numpy(float), "h": g.h.to_numpy(float),
                  "l": g.l.to_numpy(float), "c": g.c.to_numpy(float)}
    return out


def main() -> None:
    con = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    D = con.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open o, high h, low l, close c, volume v FROM bars
        WHERE universe<>'index' QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {U}) = 1
        ORDER BY ticker, date""").fetchdf()
    con.close(); log("daily rows", len(D))
    groups = {t: g for t, g in D.groupby("ticker", sort=False)}
    tickers = list(groups)
    RSD = rita.rsplit_dates(None)
    rows_t, rows_d, rows_c = [], [], []
    for k in range(0, len(tickers), CHUNK):
        part = tickers[k:k + CHUNK]
        h4, h1 = _intraday("4h", part), _intraday("1h", part)
        v4 = rita.v4_keys_for(part)
        for t in part:
            g = groups[t]
            ev = rita.compute(g.d.to_numpy(), g.o.to_numpy(float), g.h.to_numpy(float), g.l.to_numpy(float),
                              g.c.to_numpy(float), g.v.to_numpy(float), h4.get(t), h1.get(t), v4.get(t, {}), RSD.get(t))
            for d, e in zip(g.d.to_numpy(), ev):
                if e:
                    rows_t.append(t); rows_d.append(d); rows_c.append(" ".join(e))
        log(f"{min(k + CHUNK, len(tickers))}/{len(tickers)} tickers, {len(rows_t)} signal days")
    out = pd.DataFrame({"ticker": rows_t, "date": rows_d, "rita": rows_c})
    tmp = OUT + ".tmp"; out.to_parquet(tmp, index=False); os.replace(tmp, OUT)
    cnt = {c_: int(out.rita.str.split().apply(lambda z: c_ in z).sum()) for c_ in rita.ALL_CODES}
    log("saved", len(out), "→", OUT, "| fires:", cnt)


if __name__ == "__main__":
    main()
