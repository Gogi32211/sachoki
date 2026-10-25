import os, json, re, requests, collections
from concurrent.futures import ThreadPoolExecutor
from dotenv import load_dotenv
load_dotenv("/Users/sachoki/Desktop/sachoki-desktop/backend/.env"); KEY = os.environ["MASSIVE_API_KEY"]
D = "/Volumes/QUANT_RESEARCH/source_data/hist_1d"
U = json.load(open(f"{D}/untyped_liquid.json"))
FUNDT = {"ETF", "ETN", "ETV", "ETS", "FUND", "PFD", "WARRANT", "RIGHT", "UNIT", "SP", "BASKET", "LT", "OS", "GDR", "NYRS", "AGEN", "EQLK", "BOND", "ADRP", "ADRW", "ADRR", "IX"}
FUNDN = re.compile(r"\b(ETF|ETN|FUND|ISHARES|SPDR|PROSHARES|POWERSHARES|INDEX|DIREXION|VANGUARD|SELECT SECTOR|WISDOMTREE|MARKET VECTORS|VANECK|GUGGENHEIM|INVESCO|NOTES?|PREFERRED|PFD|WARRANTS?|RIGHTS?|UNITS?|DEBENTURES?|DEPOSITARY SHARES?|ULTRASHORT|ULTRA PRO|2X|3X|BEAR|BULL|VOLATILITY|COMMODITY|HOLDRS?|STREETTRACKS|BARCLAYS BANK|TRACKERS?)\b", re.I)
def q(t):
    out = []
    for act in ("false", "true"):
        try:
            js = requests.get(f"https://api.massive.com/v3/reference/tickers?ticker={t}&active={act}&limit=50&apiKey={KEY}", timeout=30).json()
            out += [(r.get("type"), r.get("name") or "") for r in js.get("results", [])]
        except Exception:
            pass
    return t, out
res = {}
with ThreadPoolExecutor(10) as ex:
    for t, out in ex.map(q, U): res[t] = out
cls = {}
for t, out in res.items():
    if re.fullmatch(r"Z[A-Z]ZZT|.*TEST.*", t) or not re.fullmatch(r"[A-Z]{1,5}", t): cls[t] = "x_symbol"; continue
    tys = {ty for ty, _ in out}; names = " | ".join(n for _, n in out)
    if tys & {"CS", "ADRC"}: cls[t] = "stock"
    elif tys & FUNDT: cls[t] = "fund_type"
    elif names and FUNDN.search(names): cls[t] = "fund_name"
    elif names: cls[t] = "stock_by_name"
    else: cls[t] = "unknown"
json.dump({"class": cls, "raw": res}, open(f"{D}/untyped_classified.json", "w"))
c = collections.Counter(cls.values()); print(c)
for k in ("stock_by_name", "fund_name", "unknown"):
    ex_ = [f"{t}:{(res[t][0][1] if res[t] else '')[:30]}" for t, v in cls.items() if v == k][:12]; print(k, ex_)
