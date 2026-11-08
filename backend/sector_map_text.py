"""⚠️ NOT USED for the maps since 2026-11-08: keyword guesses agreed with the official SEC SIC only 523/951 (55 %) → sector_map_edgar.py. Kept only for the SPAC / Funds & Notes type labels.
sector_map_text.py — second pass for tickers Massive gives NO SIC code (foreign issuers filing 40-F / 20-F, ADRs, funds, notes,
preferreds, SPACs; 2026-11-08). Re-fetches Massive reference name + description for them and classifies by keywords:
  ETF / fund / BDC / notes / preferred / units → 'Funds & Notes'   ·   Blank Checks → 'SPAC'
  else the first matching sector rule below (name first, then the first 600 characters of the description).
APPROXIMATE — display grouping only. Result merged into data/sector_map_ext.json (sector_map.json and the RS gate are untouched);
classifications listed in data/sector_map_text.json for review. usage: backend/.venv/bin/python sector_map_text.py"""
import os, re, json, time
from concurrent.futures import ThreadPoolExecutor
from collections import Counter
from data_massive import _massive_reference, _TRANSIENT

HERE = os.path.dirname(os.path.abspath(__file__)); DATA = os.path.join(HERE, "..", "data")
EXT, CACHE, OUT = (os.path.join(DATA, f) for f in ("sector_map_ext.json", "massive_ref_cache.json", "sector_map_text.json"))
ext = json.load(open(EXT)); cache = json.load(open(CACHE))
FUND = re.compile(r"\b(etf|fund|funds|bdc|notes? due|% notes|preferred|depositary shares.*preferred|perpetual|units?,? series|trust units|index|ishares|spdr|proshares|direxion|invesco|vanguard|etn)\b", re.I)
STRONG = [("Consumer Discretionary", r"\b(electric vehicles?|smart ev|ev maker|automakers?|auto(mobile)?s?|e-commerce|online retail)\b"),
          ("Technology", r"\b(semiconductor\w*|software|saas|cloud platform|website|web development)\b"),
          ("Energy", r"\b(uranium|oil and gas|crude oil|natural gas|tankers?)\b"),
          ("Financials", r"\b(bank\w*|banco|insurance)\b")]
OVERRIDE = {"BABA": "Consumer Discretionary", "PDD": "Consumer Discretionary", "JD": "Consumer Discretionary", "CCJ": "Energy", "WIX": "Technology",
            "NVMI": "Technology", "MANU": "Communication Services", "SHOP": "Technology", "SPOT": "Communication Services", "SE": "Consumer Discretionary"}
RULES = [("Materials", r"\b(gold|silver|mining|mines|mine|minerals?|metals?|copper|lithium|graphite|potash|nickel|zinc|platinum|palladium|steel|chemicals?|fertili[sz]er|cement|paper|packaging|resources)\b"),
         ("Energy", r"\b(oil|gas|lng|lpg|petroleum|tankers?|drilling|offshore|uranium|refin\w*|pipeline|energy)\b"),
         ("Healthcare", r"\b(pharma\w*|therapeutics?|biotech\w*|bio\w*|medical|medicine|health\w*|clinical|diagnostics?|oncology|vaccines?|genetic\w*|surgical|hospital)\b"),
         ("Financials", r"\b(bank\w*|banco|financial|finance|insurance|reinsurance|credit|lending|loan|capital corp|asset management|payments?|fintech|brokerage|exchange)\b"),
         ("Technology", r"\b(technolog\w*|semiconductor\w*|software|micro\w*|electronic\w*|digital|cloud|computing|quantum|photonic\w*|chips?|ai|artificial intelligence|data|cyber\w*|internet|saas)\b"),
         ("Communication Services", r"\b(telecom\w*|communications?|media|entertainment|music|broadcast\w*|television|tv|games?|gaming|social|advertising|telus|bce)\b"),
         ("Consumer Staples", r"\b(food\w*|beverage\w*|farms?|agri\w*|eggs?|grocer\w*|tobacco|brew\w*|dairy|meat|poultry|cosmetics?)\b"),
         ("Consumer Discretionary", r"\b(auto\w*|vehicles?|ev|electric vehicles?|retail\w*|e-commerce|ecommerce|hotels?|travel|education\w*|apparel|fashion|home|furniture|restaurants?|leisure|cruise|casino|luxury|toys?)\b"),
         ("Industrials", r"\b(airlines?|aviation|aerospace|defen[cs]e|shipping|ships?|maritime|marine|logistics|freight|containers?|construction|engineering|machinery|industrial\w*|transport\w*|rail\w*|drones?|staffing)\b"),
         ("Real Estate", r"\b(real estate|propert\w*|reit|realty|land)\b"),
         ("Utilities", r"\b(utilit\w*|power generation|electricity|water supply|renewable\w*|solar|wind)\b")]
todo = [t for t, s in ext.items() if not s]
print("blank in ext:", len(todo), flush=True)


def get(t):
    for k in range(3):
        r = _massive_reference(t)
        if r is _TRANSIENT:
            time.sleep(2 + 3 * k); continue
        return t, ({"name": r.get("name") or "", "desc": (r.get("description") or "")[:600], "industry": r.get("industry") or ""} if r else {})
    return t, {}


DESC = os.path.join(DATA, "massive_desc_cache.json"); dc = json.load(open(DESC)) if os.path.exists(DESC) else {}
with ThreadPoolExecutor(6) as ex:
    got = {**{t: dc[t] for t in todo if t in dc}, **dict(ex.map(get, [t for t in todo if t not in dc]))}
json.dump({**dc, **got}, open(DESC, "w"))
res = {}; why = Counter()
for t, r in got.items():
    nm, ds, ind = r.get("name", ""), r.get("desc", ""), r.get("industry", "")
    if ind == "Blank Checks" or re.search(r"\b(acquisition corp|spac)\b", nm, re.I):
        s = "SPAC"
    elif FUND.search(nm):
        s = "Funds & Notes"
    elif t in OVERRIDE:
        s = OVERRIDE[t]
    else:
        txt = f"{nm} {ds}"
        s = (next((sec for sec, rx in STRONG if re.search(rx, txt, re.I)), "") or next((sec for sec, rx in RULES if re.search(rx, nm, re.I)), "")
             or next((sec for sec, rx in RULES if re.search(rx, ds, re.I)), ""))
    res[t] = {"sector": s, "name": nm, "how": "name/description keywords" if s not in ("SPAC", "Funds & Notes") else "type"}
    why[s or "unclassified"] += 1
    if s:
        ext[t] = s
json.dump(res, open(OUT, "w"), ensure_ascii=False, indent=0, sort_keys=True)
tmp = EXT + ".tmp"; json.dump(ext, open(tmp, "w"), indent=0, sort_keys=True); os.replace(tmp, EXT)
print(why.most_common()); print("still blank:", sum(1 for v in ext.values() if not v))
