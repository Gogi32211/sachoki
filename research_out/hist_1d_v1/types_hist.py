import os, json, requests
from dotenv import load_dotenv
load_dotenv("/Users/sachoki/Desktop/sachoki-desktop/backend/.env"); KEY = os.environ["MASSIVE_API_KEY"]
P = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/ticker_types.json"
out = json.load(open(P)); n0 = len(out)
for y in range(2004, 2022):
    for md in ("01-15", "07-15"):
        for typ in ("CS", "ADRC"):
            url = f"https://api.massive.com/v3/reference/tickers?market=stocks&type={typ}&date={y}-{md}&limit=1000&apiKey={KEY}"; k = 0
            while url:
                js = requests.get(url, timeout=60).json()
                for r in js.get("results", []):
                    out.setdefault(r["ticker"], typ); k += 1
                url = js.get("next_url"); url = f"{url}&apiKey={KEY}" if url else None
            print(y, md, typ, k, len(out), flush=True)
json.dump(out, open(P, "w")); print("types", n0, "->", len(out))
