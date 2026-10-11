"""data/turn_pct.parquet — 🔄 TURN% for every 1D ticker-day with 15m data (TURN_PCT_V1).

The history store that sequence search reads. Superchart / Ultra compute the same number live
through turn_pct.py. READ-ONLY on studio_analytics + studio_15m, atomic replace — the same contract
as vol7_build / lbal_build, so it runs in the nightly right after the 15m enriched top-up.

  python turn_pct_build.py
"""
from __future__ import annotations
import os, sys, time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import duckdb
import numpy as np
import pandas as pd

import turn_pct as tp
from studio.paths import ANALYTICS_DB, db_path
from studio.db import UNIVERSE_PRIORITY_SQL

OUT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "turn_pct.parquet")


def build() -> dict:
    t0 = time.time()
    c = duckdb.connect(db_path("15m"), read_only=True)
    V = c.execute("""
        WITH b AS (SELECT ticker, CAST(date AS DATE) d, date t, volume v FROM bars WHERE volume > 0),
        g AS (SELECT ticker, d, min(t) tf, max(t) tl, count(*) n, sum(v) sv,
                     arg_min(v, t) vf, arg_max(v, t) vl FROM b GROUP BY ticker, d HAVING count(*) >= 3),
        mm AS (SELECT b.ticker, b.d, max(b.v) midmax FROM b JOIN g USING (ticker, d)
               WHERE b.t > g.tf AND b.t < g.tl GROUP BY b.ticker, b.d)
        SELECT g.ticker, CAST(g.d AS VARCHAR) d,
               g.vf / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0) o,
               g.vl / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0) c,
               mm.midmax / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0) m
        FROM g LEFT JOIN mm USING (ticker, d) ORDER BY g.ticker, g.d""").fetchdf()
    c.close()
    V = V.sort_values(["ticker", "d"]).reset_index(drop=True)
    gc = V.groupby("ticker", sort=False).c
    V["crel"] = V.c / gc.transform(lambda s: s.shift(1).rolling(60, min_periods=40).median())
    V["cp"] = gc.shift(1)
    V["state"] = tp.state_codes(V.o, V.c, V.m, V.crel, V.cp)
    a = duckdb.connect(ANALYTICS_DB, read_only=True)
    D = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, high, low, close FROM bars WHERE universe <> 'index'
                      QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {UNIVERSE_PRIORITY_SQL}) = 1
                      ORDER BY ticker, date""").fetchdf()
    a.close()
    D["st"] = np.concatenate([tp.location_codes(g.high.to_numpy(), g.low.to_numpy(), g.close.to_numpy())
                              for _, g in D.groupby("ticker", sort=False)])
    X = D[["ticker", "d", "st"]].merge(V[["ticker", "d", "state"]], on=["ticker", "d"], how="inner")
    pct, base, mult = tp.turn_pct(X.st.to_numpy(), X.state.to_numpy())
    X["turn_pct"], X["turn_base"], X["turn_x"] = pct, base, mult
    X = X.dropna(subset=["turn_pct"])
    X["turn_pct"] = X.turn_pct.astype("int16"); X["turn_base"] = X.turn_base.astype("int16")
    X["date"] = pd.to_datetime(X.d).dt.date
    out = X[["ticker", "date", "turn_pct", "turn_base", "turn_x"]]
    tmp = OUT + ".tmp"
    out.to_parquet(tmp, index=False)
    os.replace(tmp, OUT)
    res = {"rows": len(out), "tickers": int(out.ticker.nunique()), "last": str(out.date.max()),
           "seconds": round(time.time() - t0, 1)}
    print(f"[turn_pct_build] {res}", flush=True)
    return res


if __name__ == "__main__":
    build()
