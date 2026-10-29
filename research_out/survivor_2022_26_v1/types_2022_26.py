"""Extend hist ticker_types.json (CS / ADRC) with reference snapshots 2022-01 … 2026-10 (delisted names included via date=)."""
import os, json, time, requests
from dotenv import load_dotenv
load_dotenv("/Users/sachoki/Desktop/sachoki-desktop/backend/.env"); KEY = os.environ["MASSIVE_API_KEY"]
P = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/ticker_types.json"
out = json.load(open(P)); n0 = len(out); new = {}
dates = [f"{y}-{md}" for y in range(2022, 2027) for md in ("01-15", "04-15", "07-15", "10-15")] 
for d in [x for x in dates if x <= "2026-10-15"]:
    for typ in ("CS", "ADRC"):
        url = f"https://api.massive.com/v3/reference/tickers?market=stocks&type={typ}&date={d}&limit=1000&apiKey={KEY}"; k = 0
        while url:
            for a in range(6):
                try:
                    js = requests.get(url, timeout=90).json(); break
                except Exception as e:
                    print("retry", a, str(e)[:60], flush=True); time.sleep(3 + 5 * a)
            else:
                raise SystemExit("FAILED " + d + " " + typ)
            for r in js.get("results", []):
                new.setdefault(r["ticker"], typ); out.setdefault(r["ticker"], typ); k += 1
            url = js.get("next_url"); url = f"{url}&apiKey={KEY}" if url else None
        print(d, typ, k, len(out), flush=True)
json.dump(out, open(P + ".tmp", "w")); os.replace(P + ".tmp", P)
json.dump(new, open("/Users/sachoki/Desktop/sachoki-desktop/research_out/survivor_2022_26_v1/types_2022_26.json", "w"))
print("types", n0, "->", len(out), "· seen 2022-26:", len(new))
