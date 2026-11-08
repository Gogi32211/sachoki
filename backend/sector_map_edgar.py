"""sector_map_edgar.py — EXACT sector for tickers that sector_map_text.py could only guess (2026-11-08, user: "zustad ar shegvizlia mivutitot?").

Massive reference had no SIC for them; SEC EDGAR has the company's official SIC code (data.sec.gov/submissions/CIK*.json).
ticker → CIK from sec.gov/files/company_tickers.json, SIC → sector with the app's own data_massive._sic_to_sector (same rule
as every other sector in data/sector_map.json). Cache data/edgar_sic_cache.json. Rate ≤ 8 req/s (SEC limit 10).
Writes data/sector_map_edgar.json {ticker: {sic, sic_desc, sector, keyword_sector}} and prints keyword-vs-exact agreement."""
import json, os, time, urllib.request
from data_massive import _sic_to_sector

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
D = os.path.join(ROOT, "data"); CACHE = os.path.join(D, "edgar_sic_cache.json")
UA = {"User-Agent": "sachoki-research research-bot"}


def fetch(url):
    for k in range(4):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=30) as r:
                return json.loads(r.read())
        except Exception as e:
            if getattr(e, "code", None) == 404:
                return None
            time.sleep(2 * (k + 1))
    return None


def main():
    T = fetch("https://www.sec.gov/files/company_tickers.json")
    cik = {v["ticker"].upper().replace("-", "."): v["cik_str"] for v in T.values()}
    text = json.load(open(os.path.join(D, "sector_map_text.json")))
    todo = {k: v for k, v in text.items() if v.get("how") != "type"}
    cache = json.load(open(CACHE)) if os.path.exists(CACHE) else {}
    out = {}
    for i, (tk, v) in enumerate(sorted(todo.items())):
        c = cik.get(tk) or cik.get(tk.replace(".", "-"))
        if not c:
            continue
        key = str(c)
        if key not in cache:
            j = fetch(f"https://data.sec.gov/submissions/CIK{int(c):010d}.json") or {}
            cache[key] = {"sic": j.get("sic") or "", "sic_desc": j.get("sicDescription") or "", "name": j.get("name") or ""}
            time.sleep(0.13)
            if i % 100 == 0:
                json.dump(cache, open(CACHE, "w")); print(i, tk, cache[key], flush=True)
        e = cache[key]; sic = int(e["sic"]) if str(e["sic"]).isdigit() else 0
        out[tk] = {"cik": c, "sic": sic, "sic_desc": e["sic_desc"], "sector": _sic_to_sector(sic) if sic else "", "keyword_sector": v.get("sector", "")}
    json.dump(cache, open(CACHE, "w"))
    json.dump(out, open(os.path.join(D, "sector_map_edgar.json"), "w"), indent=1, sort_keys=True)
    got = [o for o in out.values() if o["sector"]]
    both = [o for o in got if o["keyword_sector"]]
    agree = sum(o["sector"] == o["keyword_sector"] for o in both)
    print(f"keyword tickers {len(todo)} · in EDGAR {len(out)} · exact sector {len(got)} · keyword agreed {agree}/{len(both)} · "
          f"newly filled (keyword blank) {sum(not o['keyword_sector'] for o in got)}")


if __name__ == "__main__":
    main()
