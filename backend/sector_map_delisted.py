"""sector_map_delisted.py — exact sector for blank tickers that are NOT in EDGAR's current ticker list (mostly delisted /
acquired) — 2026-11-08, user "ki, gaakete".
1. Massive /v3/reference/tickers?ticker=X&active=false (and active=true) → name, cik, type, delisted date (the API key stays
   inside data_massive; never printed).
2. cik → SEC submissions SIC (cache data/edgar_sic_cache.json); no cik → exact normalised-name match in EDGAR's full company
   list (cik-lookup-data.txt), only when the match is unique.
3. SIC → sector with data_massive._sic_to_sector. Banks that file with the FDIC, not the SEC (FRBA, HIFS, TOWN) → Financials.
Writes data/sector_map_delisted.json and fills only BLANK entries of data/sector_map.json and data/sector_map_ext.json."""
import json, os, re, sys, time
from data_massive import _sic_to_sector, _session, massive_key, _BASE
from sector_map_edgar import fetch, CACHE, D

G = {'Technology', 'Healthcare', 'Financials', 'Industrials', 'Materials', 'Consumer Discretionary', 'Consumer Staples',
     'Energy', 'Utilities', 'Communication Services', 'Real Estate'}
FDIC_BANKS = {"FRBA", "HIFS", "TOWN"}
SUF = r"\b(INC|CORP|CORPORATION|CO|COMPANY|LTD|LIMITED|PLC|LLC|LP|NV|SA|AG|HOLDINGS?|GROUP|TRUST|THE|CLASS [A-Z]|COMMON STOCK|ORDINARY SHARES?|AMERICAN DEPOSITARY SHARES?|ADS|ADR)\b"
norm = lambda s: re.sub(r"\s+", " ", re.sub(SUF, " ", re.sub(r"[^A-Z0-9 ]", " ", (s or "").upper()))).strip()


def massive(tk):
    for active in ("false", "true"):
        r = _session().get(f"{_BASE}/v3/reference/tickers", params={"ticker": tk, "active": active, "market": "stocks", "apiKey": massive_key()}, timeout=20)
        if r.status_code == 200 and r.json().get("results"):
            d = r.json()["results"][0]
            return {"name": d.get("name", ""), "cik": d.get("cik", ""), "type": d.get("type", ""), "delisted": d.get("delisted_utc", ""), "active": d.get("active")}
    return {}


def main(lookup_path):
    m = json.load(open(os.path.join(D, "sector_map.json"))); x = json.load(open(os.path.join(D, "sector_map_ext.json")))
    e = json.load(open(os.path.join(D, "sector_map_edgar.json")))
    B = sorted(k for k, v in m.items() if not v and x.get(k) not in ("SPAC", "Funds & Notes") and k not in e)
    byname = {}
    for line in open(lookup_path, errors="ignore"):
        p = line.rstrip("\n").rsplit(":", 2)
        if len(p) == 3 and p[1].isdigit():
            byname.setdefault(norm(p[0]), set()).add(int(p[1]))
    cache = json.load(open(CACHE)); out = {}
    for tk in B:
        r = massive(tk); cik, how = r.get("cik") or "", "massive cik"
        if not cik and r.get("name"):
            hit = byname.get(norm(r["name"]), set()); cik, how = (str(next(iter(hit))), "name match") if len(hit) == 1 else ("", f"name match {len(hit)}")
        sic, desc = 0, ""
        if cik:
            key = str(int(cik))
            if key not in cache:
                j = fetch(f"https://data.sec.gov/submissions/CIK{int(cik):010d}.json") or {}
                cache[key] = {"sic": j.get("sic") or "", "sic_desc": j.get("sicDescription") or "", "name": j.get("name") or ""}; time.sleep(0.13)
            sic = int(cache[key]["sic"]) if str(cache[key]["sic"]).isdigit() else 0; desc = cache[key]["sic_desc"]
        sec = _sic_to_sector(sic) if sic else ""
        if not sec and desc.startswith("Agricultural"):
            sec = "Consumer Staples"
        if tk in FDIC_BANKS and not sec:
            sec, how = "Financials", "FDIC-filing bank"
        out[tk] = {**r, "cik": cik, "how": how, "sic": sic, "sic_desc": desc, "sector": sec}
        print(tk, out[tk]["name"][:40], how, sic, desc[:35], "→", sec or "—", flush=True)
    json.dump(cache, open(CACHE, "w"))
    json.dump(out, open(os.path.join(D, "sector_map_delisted.json"), "w"), indent=1, sort_keys=True)
    n = 0
    for tk, o in out.items():
        if o["sector"] in G:
            m[tk] = o["sector"]; n += 1
            if not x.get(tk):
                x[tk] = o["sector"]
        elif o["sic_desc"] == "Blank Checks" or "ACQUISITION" in (o.get("name") or "").upper():
            x.setdefault(tk, "") or None
            if not x.get(tk):
                x[tk] = "SPAC"
    json.dump(m, open(os.path.join(D, "sector_map.json"), "w"), indent=0, sort_keys=True)
    json.dump(x, open(os.path.join(D, "sector_map_ext.json"), "w"), indent=0, sort_keys=True)
    print(f"blank checked {len(B)} · filled exact {n} · still blank in sector_map.json {sum(1 for v in m.values() if not v)} of {len(m)}")


if __name__ == "__main__":
    main(sys.argv[1])
