"""Pre-2021 daily history for research (2026-10-25, user: Developer plan for one month, "Developer-ze gadavikvane, daiwye").

Massive grouped-daily endpoint: one call = every US stock that traded that session (delisted names included →
survivorship-free), split-adjusted as of today. Written one gzip JSON per session to the research SSD:
  /Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/YYYY-MM-DD.json.gz
Research-only raw store — nothing here touches studio_analytics.duckdb. Idempotent (skips existing files), so it can
be re-run after a failure. The Developer plan reaches back 10 years (first session 2016-10-27).
usage: .venv/bin/python hist_backfill_fetch.py [FIRST] [LAST]   (defaults 2016-10-27 .. 2021-12-31)
"""
from __future__ import annotations

import gzip, json, os, sys, time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

import requests
from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))
KEY = os.environ["MASSIVE_API_KEY"]
OUT = "/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d"
URL = "https://api.massive.com/v2/aggs/grouped/locale/us/market/stocks/{d}?adjusted=true&include_otc=false&apiKey={k}"


def fetch(d: str) -> tuple[str, str]:
    path = os.path.join(OUT, f"{d}.json.gz")
    if os.path.exists(path):
        return d, "skip"
    for attempt in range(5):
        try:
            r = requests.get(URL.format(d=d, k=KEY), timeout=60)
            if r.status_code == 429:
                time.sleep(2 + 3 * attempt); continue
            r.raise_for_status()
            js = r.json()
            if js.get("status") not in ("OK", "DELAYED"):
                return d, f"status {js.get('status')}: {str(js.get('message'))[:80]}"
            res = js.get("results") or []
            if not res:
                return d, "empty (holiday)"
            with gzip.open(path + ".tmp", "wt") as f:
                json.dump(res, f)
            os.replace(path + ".tmp", path)
            return d, f"ok {len(res)}"
        except Exception as e:                      # network hiccup → retry
            err = str(e)[:80]; time.sleep(1 + 2 * attempt)
    return d, f"FAILED {err}"


def main(first="2016-10-27", last="2021-12-31"):
    os.makedirs(OUT, exist_ok=True)
    d0, d1 = date.fromisoformat(first), date.fromisoformat(last)
    days = [(d0 + timedelta(k)).isoformat() for k in range((d1 - d0).days + 1) if (d0 + timedelta(k)).weekday() < 5]
    t0 = time.time(); stats = {}
    with ThreadPoolExecutor(8) as ex:
        for k, (d, s) in enumerate(ex.map(fetch, days)):
            key = s.split()[0]; stats[key] = stats.get(key, 0) + 1
            if key in ("FAILED", "status"):
                print(d, s, flush=True)
            if k % 100 == 0:
                print(f"[{time.time()-t0:5.0f}s] {d} {s}  {stats}", flush=True)
    print("done", stats, f"{time.time()-t0:.0f}s")


if __name__ == "__main__":
    main(*sys.argv[1:3])
