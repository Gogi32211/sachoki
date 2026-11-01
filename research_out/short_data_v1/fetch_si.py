"""A2 — short interest history from Massive (/stocks/v1/short-interest, FINRA bi-monthly; available 2017-12-29 onward).
Writes /Volumes/QUANT_RESEARCH/source_data/short_interest/si.parquet:
  ticker, settlement_date, short_interest, avg_daily_volume, days_to_cover, known_from
known_from = settlement_date + 12 calendar days (FINRA publishes ~7 business days after settlement) — the only date a
study may join on (no look-ahead). Resumable: one parquet chunk per settlement date in chunks/."""
import os, sys, time, json
import pandas as pd, requests
from dotenv import dotenv_values
K = dotenv_values("/Users/sachoki/Desktop/sachoki-desktop/backend/.env").get("MASSIVE_API_KEY")
OUT = "/Volumes/QUANT_RESEARCH/source_data/short_interest"; CH = f"{OUT}/chunks"; os.makedirs(CH, exist_ok=True)
S = requests.Session(); BASE = "https://api.massive.com/stocks/v1/short-interest"
log = lambda *a: print(time.strftime("%H:%M:%S"), *a, flush=True)


def get(url, params=None):
    for k in range(5):
        try:
            r = S.get(url, params=params, timeout=60)
            if r.status_code == 200:
                return r.json()
            if r.status_code == 429:
                time.sleep(5 * (k + 1)); continue
            log("http", r.status_code, r.text[:120].replace(K, "***")); time.sleep(2)
        except Exception as e:
            log("err", str(e)[:120].replace(K, "***")); time.sleep(3)
    return None


# 1. the settlement calendar: walk AAPL (present on every date) — then each date in full
dates, url, p = [], BASE, {"ticker": "AAPL", "limit": 1000, "sort": "settlement_date.asc", "apiKey": K}
while url:
    j = get(url, p); p = {"apiKey": K}
    if not j: break
    dates += [r["settlement_date"] for r in j.get("results", [])]; url = j.get("next_url")
dates = sorted(set(dates)); log("settlement dates", len(dates), dates[:1], dates[-1:])
for d in dates:
    f = f"{CH}/{d}.parquet"
    if os.path.exists(f):
        continue
    rows, url, p = [], BASE, {"settlement_date": d, "limit": 50000, "apiKey": K}
    while url:
        j = get(url, p); p = {"apiKey": K}
        if not j: break
        rows += j.get("results", []); url = j.get("next_url")
    if rows:
        pd.DataFrame(rows).to_parquet(f, index=False); log(d, len(rows))
df = pd.concat([pd.read_parquet(f"{CH}/{f}") for f in sorted(os.listdir(CH)) if f.endswith(".parquet")], ignore_index=True)
df["known_from"] = (pd.to_datetime(df.settlement_date) + pd.Timedelta(days=12)).dt.strftime("%Y-%m-%d")
df.to_parquet(f"{OUT}/si.parquet", index=False)
cov = df.groupby(df.settlement_date.str[:4]).ticker.nunique().to_dict()
json.dump({"rows": len(df), "dates": len(dates), "first": dates[0] if dates else None, "last": dates[-1] if dates else None,
           "tickers_per_year": cov}, open(f"{os.path.dirname(os.path.abspath(__file__))}/si_coverage.json", "w"), indent=1)
log("done", len(df), cov)
