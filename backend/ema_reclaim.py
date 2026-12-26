"""89↺ — EMA89 touch-and-reclaim display chip (2026-11-09, user "89↺ chipi daamate superchartze").
First bar of: EMA34 > EMA89 AND low < EMA89 AND close > EMA89 (EMA on the ticker's full daily close history, ewm adjust=False,
>= 200 bars of history) — the H3 definition of research_out/ema34_89_v1. Measured: EMA34_89_V1 +0.37 market-excess (14/18 yrs) but
the A5 audit day-mean is only +0.17 pp (KILL on +50 bp cost); on validated edges it adds nothing (EDGE_X_89R_V1 0/2). Display only."""
import os
import numpy as np
import pandas as pd

_DB = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "studio_analytics.duckdb")


def flags(d, low, close):
    c = pd.Series(close, dtype=float)
    e34 = c.ewm(span=34, adjust=False).mean().to_numpy(); e89 = c.ewm(span=89, adjust=False).mean().to_numpy()
    r = (e34 > e89) & (np.asarray(low, float) < e89) & (np.asarray(close, float) > e89)
    r[:200] = False
    first = r & ~np.r_[False, r[:-1]]
    return {str(x)[:10]: round(float((cc / e - 1) * 100), 1) for x, f, cc, e in zip(d, first, close, e89) if f}


def attach_bars(result: list, ticker: str) -> None:
    if not result or not ticker:
        return
    import duckdb
    from studio.db import UNIVERSE_PRIORITY_SQL as _UPS
    con = duckdb.connect(_DB, read_only=True)
    try:
        from studio.fill_paths import bars_con; con = bars_con(con, ticker)
        df = con.execute(f"""SELECT CAST(date AS VARCHAR)[:10] d, low, close FROM bars WHERE ticker = ? AND universe <> 'index'
                            QUALIFY row_number() OVER (PARTITION BY date ORDER BY {_UPS}) = 1 ORDER BY date""", [ticker.upper()]).fetchdf()
    finally:
        con.close()
    if len(df) < 200:
        return
    m = flags(df.d.to_numpy(), df.low.to_numpy(float), df.close.to_numpy(float))
    for b in result:
        v = m.get(str(b.get("date"))[:10])
        if v is not None:
            b["e89r"] = v          # close above EMA89, % (how far it closed back over the line)
