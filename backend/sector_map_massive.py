"""sector_map_massive.py — fill the remaining blank / missing sectors from Massive SIC codes (2026-11-08, user "sector map Massive
SIC-it shevavsot"). Writes data/sector_map_ext.json = data/sector_map.json + every ticker traded in the 1D DB since 2026-08-01 whose
sector was blank or missing, resolved from Massive /v3/reference/tickers (data_massive._massive_reference → its _sic_to_sector, then
sector_map_fill.INDUSTRY_TO_SECTOR for SIC descriptions that function leaves blank). data/sector_map.json itself is NOT touched: it
feeds the 🏆 RS gate (sector ETF benchmark), so merging is a separate decision. Fetch results cached in data/massive_ref_cache.json.
usage: backend/.venv/bin/python sector_map_massive.py"""
import os, json, time, duckdb
from concurrent.futures import ThreadPoolExecutor
from collections import Counter
from data_massive import _massive_reference, _TRANSIENT
from sector_map_fill import INDUSTRY_TO_SECTOR
from studio.paths import ANALYTICS_DB

HERE = os.path.dirname(os.path.abspath(__file__)); DATA = os.path.join(HERE, "..", "data")
MAP, EXT, CACHE = (os.path.join(DATA, f) for f in ("sector_map.json", "sector_map_ext.json", "massive_ref_cache.json"))
smap = json.load(open(MAP)); cache = json.load(open(CACHE)) if os.path.exists(CACHE) else {}
con = duckdb.connect(ANALYTICS_DB, read_only=True)
tks = [r[0] for r in con.execute("SELECT DISTINCT ticker FROM bars WHERE date >= DATE '2026-08-01'").fetchall()]; con.close()
todo = [t for t in tks if not smap.get(t) and t not in cache]
print("DB tickers", len(tks), "| blank/missing in sector_map", sum(1 for t in tks if not smap.get(t)), "| to fetch", len(todo), flush=True)


def get(t):
    for k in range(3):
        r = _massive_reference(t)
        if r is _TRANSIENT:
            time.sleep(2 + 3 * k); continue
        return t, ({"sector": r.get("sector") or "", "industry": r.get("industry") or "", "name": r.get("name") or ""} if r else {})
    return t, None


done = 0
with ThreadPoolExecutor(6) as ex:
    for t, r in ex.map(get, todo):
        if r is not None:
            cache[t] = r
        done += 1
        if done % 200 == 0:
            json.dump(cache, open(CACHE, "w")); print("fetched", done, "/", len(todo), flush=True)
json.dump(cache, open(CACHE, "w"))
ext = dict(smap); why = Counter()
for t in tks:
    if smap.get(t):
        continue
    r = cache.get(t) or {}
    s = r.get("sector") or INDUSTRY_TO_SECTOR.get(r.get("industry") or "", "")
    ext[t] = s
    why["filled" if s else ("no SIC from Massive (fund / ADR / SPAC / preferred)" if not r.get("industry") else f"SIC not mapped: {r.get('industry')}")] += 1
tmp = EXT + ".tmp"; json.dump(ext, open(tmp, "w"), indent=0, sort_keys=True); os.replace(tmp, EXT)
print("written", EXT); [print(f"  {v:5d}  {k}") for k, v in why.most_common(25)]
print("sectors among the filled:", Counter(ext[t] for t in tks if not smap.get(t) and ext.get(t)).most_common())
