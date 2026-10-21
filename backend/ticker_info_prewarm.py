"""Pre-warm data/ticker_info_cache.json for every DB ticker (name/sector/industry via Massive
/v3/reference, 4 concurrent, same code path as the backend). Run after a cold deploy so the first
Superchart/Ultra page never fires the reference storm. Safe to re-run: cached entries are skipped.
    usage: .venv/bin/python ticker_info_prewarm.py
"""
import os, sys, time
from concurrent.futures import ThreadPoolExecutor
HERE = os.path.dirname(os.path.abspath(__file__)); os.chdir(HERE); sys.path.insert(0, HERE)
import duckdb
from studio.paths import db_path
import data_massive as DM
if not DM._API_KEY:
    from massive_probe_run import api_key
    DM._API_KEY = api_key()          # the backend loads .env itself; a bare script must too

def main():
    c = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    tickers = [r[0] for r in c.execute("SELECT DISTINCT ticker FROM bars WHERE universe<>'index' ORDER BY 1").fetchall()]; c.close()
    DM._info_load(); have = {t for t, (v, ts) in DM._info_cache.items() if v.get("source") in ("massive", "yfinance")}
    todo = [t for t in tickers if t not in have]
    print(f"tickers {len(tickers)} · cached {len(have)} · to fetch {len(todo)}", flush=True)
    t0 = time.time(); n = {"massive": 0, "yfinance": 0, "transient": 0, "error": 0}
    with ThreadPoolExecutor(max_workers=4) as ex:
        for i, info in enumerate(ex.map(DM.get_ticker_info, todo), 1):
            n[info.get("source", "error")] = n.get(info.get("source", "error"), 0) + 1
            if i % 250 == 0:
                DM._info_flush(force=True); print(f"  {i}/{len(todo)} {n} {time.time()-t0:.0f}s", flush=True)
    DM._info_flush(force=True)
    print(f"DONE {n} in {time.time()-t0:.0f}s → {DM._INFO_PATH} ({os.path.getsize(DM._INFO_PATH)//1024} KB)", flush=True)

if __name__ == "__main__":
    main()
