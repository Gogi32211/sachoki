"""gex_daily_logger.py — daily options snapshot (GEX / ATM IV / VRP) for every LIQUID ticker
(2026-10-09, user: "ki ese gavaketot").

gex_edge_logger only records tickers that fired an edge that day, so the Superchart ⚖️ VRP row
stayed mostly empty. Options history cannot be bought — only accumulated forward — so from now
on the nightly also snapshots every ticker with a 20-day mean dollar volume >= $20M (~2,000
names), whatever fired. Same fields as the edge log, one row per (session date, ticker), written
to data/gex_daily_log.parquet. /api/gex-history merges both logs.
"""
from __future__ import annotations
import os
import sys
import time
import logging
from concurrent.futures import ThreadPoolExecutor

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
log = logging.getLogger(__name__)
_LOG_PATH = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                         "data", "gex_daily_log.parquet")
MIN_DV = 20e6
WORKERS = 8


def liquid_tickers(min_dv: float = MIN_DV) -> list[str]:
    import duckdb
    from studio.paths import db_path
    c = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    try:
        return [r[0] for r in c.execute(f"""
            WITH b AS (SELECT ticker, date, close * volume dv FROM bars WHERE universe <> 'index'
                       QUALIFY ROW_NUMBER() OVER (PARTITION BY ticker, date ORDER BY universe) = 1),
                 r AS (SELECT ticker, dv, ROW_NUMBER() OVER (PARTITION BY ticker ORDER BY date DESC) k FROM b)
            SELECT ticker FROM r WHERE k <= 20 GROUP BY ticker
            HAVING count(*) = 20 AND avg(dv) >= {float(min_dv)} ORDER BY ticker""").fetchall()]
    finally:
        c.close()


def capture(as_of: str | None = None, max_dte: int = 45) -> dict:
    from gex_engine import gex_for_ticker
    from gex_edge_logger import session_date, _dist
    t0 = time.time()
    day = as_of or session_date()
    tickers = liquid_tickers()

    def one(tk):
        try:
            g = gex_for_ticker(tk, max_dte=max_dte) or {}
        except Exception:
            return None
        if g.get("regime") is None:
            return None
        spot = g.get("spot")
        return {"date": day, "ticker": tk, "spot": spot, "regime": g.get("regime"),
                "net_gex": g.get("net_gex"), "atm_iv": g.get("atm_iv"),
                "rv_atr": g.get("rv_atr"), "vrp": g.get("vrp"),
                "gamma_flip": g.get("gamma_flip"), "power_zone": g.get("power_zone"),
                "call_wall": g.get("call_wall"), "put_wall": g.get("put_wall"),
                "max_pain": g.get("max_pain"),
                "dist_flip": _dist(spot, g.get("gamma_flip")),
                "dist_pz": _dist(spot, g.get("power_zone")),
                "dist_callwall": _dist(spot, g.get("call_wall")),
                "dist_putwall": _dist(spot, g.get("put_wall")),
                "dist_maxpain": _dist(spot, g.get("max_pain")),
                "total_oi": g.get("total_oi")}

    with ThreadPoolExecutor(WORKERS) as ex:
        rows = [r for r in ex.map(one, tickers) if r]
    if not rows:
        return {"date": day, "tickers": len(tickers), "logged": 0, "note": "no options data"}
    new = pd.DataFrame(rows)
    if os.path.exists(_LOG_PATH):
        old = pd.read_parquet(_LOG_PATH)
        new = pd.concat([old, new], ignore_index=True).drop_duplicates(["date", "ticker"], keep="last")
    tmp = _LOG_PATH + ".tmp"
    new.to_parquet(tmp, index=False)
    os.replace(tmp, _LOG_PATH)
    return {"date": day, "tickers": len(tickers), "logged": len(rows),
            "total_rows": len(new), "seconds": round(time.time() - t0, 1), "path": _LOG_PATH}


if __name__ == "__main__":
    from studio.mount_guard import require_external_volume
    require_external_volume(purpose=os.path.basename(__file__))
    logging.basicConfig(level=logging.INFO)
    import json
    print(json.dumps(capture(), indent=1, default=str))
