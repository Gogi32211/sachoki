"""data/turn_pct.parquet — 🔄 TURN% (TURN_PCT_V1) and 🔄+ TURN%+ (TURN_BOOST_V1) for every 1D ticker-day
with 15m data.

The history store that sequence search reads. Superchart / Ultra compute the same numbers live
through turn_pct.py. READ-ONLY on studio_analytics + studio_15m / 1h / 4h, atomic replace — the same
contract as vol7_build / lbal_build, so it runs in the nightly right after the 15m enriched top-up.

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


def frame() -> pd.DataFrame:
    """Every ticker-day with a 15m session: ticker, d, st, state, p0, base + the TURN%+ feature codes."""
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
    D = a.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open, high, low, close, atr_14, rsi_14,
                      coalesce(rsi2_state, '') rsi2, cci_20 FROM bars WHERE universe <> 'index'
                      QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {UNIVERSE_PRIORITY_SQL}) = 1
                      ORDER BY ticker, date""").fetchdf()
    a.close()
    D["st"] = np.concatenate([tp.location_codes(g.high.to_numpy(), g.low.to_numpy(), g.close.to_numpy())
                              for _, g in D.groupby("ticker", sort=False)])
    D["pc"] = D.groupby("ticker", sort=False).close.shift(1)
    X = D.merge(V[["ticker", "d", "state"]], on=["ticker", "d"], how="inner")
    for tf in ("1h", "4h"):
        ic = duckdb.connect(db_path(f"studio_{tf}.duckdb"), read_only=True)
        I = ic.execute(tp.INTRADAY_DAY_SQL.format(where="TRUE")).fetchdf()
        ic.close()
        I = I.rename(columns={k: f"{k}_{tf}" for k in ("rsi_last", "green_last", "rsi_min", "rev")})
        X = X.merge(I, on=["ticker", "d"], how="left")
    X = X.reset_index(drop=True)
    X["p0"], X["base"] = tp.turn_p(X.st.to_numpy(), X.state.to_numpy())
    F = tp.plus_features(X.open, X.high, X.low, X.close, X.pc, X.atr_14, X.rsi_14, X.rsi2, X.cci_20,
                         X.rsi_last_1h, X.rsi_last_4h, X.rsi_min_1h, X.rev_1h, X.rev_4h, X.green_last_1h)
    return pd.concat([X[["ticker", "d", "close", "st", "state", "p0", "base"]], F], axis=1)


def build() -> dict:
    t0 = time.time()
    X = frame().dropna(subset=["p0"])
    X["turn_pct"] = np.round(X.p0 * 100).astype("int16")
    X["turn_base"] = np.round(X.base * 100).astype("int16")
    X["turn_x"] = np.round(X.p0 / X.base.replace(0, np.nan), 2)
    pp, px = tp.turn_plus(X.st.to_numpy(), X.p0.to_numpy(), X)
    X["turn_plus"] = pd.array(pp, dtype="Int16"); X["turn_plus_x"] = px
    X["date"] = pd.to_datetime(X.d).dt.date
    out = X[["ticker", "date", "turn_pct", "turn_base", "turn_x", "turn_plus", "turn_plus_x"]]
    tmp = OUT + ".tmp"
    out.to_parquet(tmp, index=False)
    os.replace(tmp, OUT)
    res = {"rows": len(out), "tickers": int(out.ticker.nunique()), "last": str(out.date.max()),
           "turn_plus_median": float(out.turn_plus.median()), "seconds": round(time.time() - t0, 1)}
    print(f"[turn_pct_build] {res}", flush=True)
    return res


if __name__ == "__main__":
    build()
