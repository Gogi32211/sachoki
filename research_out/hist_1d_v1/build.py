"""HIST_1D_V1 — research bar frame 2016-10-27 .. 2021-12-31 from the grouped-daily store (backend/hist_backfill_fetch.py).

Output /Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist.parquet: ticker, d, open, high, low, close, volume,
atr_14, rsi_14, avg_vol_20d — the SAME formulas as studio/enricher.py (Wilder ATR/RSI via ewm alpha 1/14, adjust=False;
avg_vol_20d rolling 20, min_periods 1). Universe: common stocks + ADRs (Massive reference types CS / ADRC, active AND
delisted), so the frame is survivorship-free. Split-adjusted as of the download day. Research only — no production DB.
usage: backend/.venv/bin/python research_out/hist_1d_v1/build.py [--types]"""
import os, sys, glob, gzip, json, time
import numpy as np, pandas as pd, requests
from dotenv import load_dotenv

R = "/Users/sachoki/Desktop/sachoki-desktop"; load_dotenv(f"{R}/backend/.env"); KEY = os.environ["MASSIVE_API_KEY"]
SRC = "/Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d"
OUTD = "/Volumes/QUANT_RESEARCH/source_data/hist_1d"; os.makedirs(OUTD, exist_ok=True)
TYPES = f"{OUTD}/ticker_types.json"


def fetch_types():
    """{ticker: type} for CS and ADRC, active and delisted (a reused symbol keeps any qualifying type)."""
    out = {}
    for typ in ("CS", "ADRC"):
        for active in ("true", "false"):
            url = f"https://api.massive.com/v3/reference/tickers?market=stocks&type={typ}&active={active}&limit=1000&apiKey={KEY}"
            while url:
                js = requests.get(url, timeout=60).json()
                for r in js.get("results", []):
                    out[r["ticker"]] = typ
                url = js.get("next_url"); url = f"{url}&apiKey={KEY}" if url else None
            print(typ, active, len(out), flush=True)
    json.dump(out, open(TYPES, "w")); return out


def main():
    t0 = time.time()
    types = fetch_types() if ("--types" in sys.argv or not os.path.exists(TYPES)) else json.load(open(TYPES))
    rows = []
    for p in sorted(glob.glob(f"{SRC}/*.json.gz")):
        d = os.path.basename(p)[:10]
        df = pd.DataFrame(json.load(gzip.open(p)))[["T", "o", "h", "l", "c", "v"]]
        df = df[df["T"].isin(types)]; df.insert(1, "d", d); rows.append(df)
    B = pd.concat(rows, ignore_index=True).rename(columns={"T": "ticker", "o": "open", "h": "high", "l": "low", "c": "close", "v": "volume"})
    B = B.dropna(subset=["open", "high", "low", "close"]).sort_values(["ticker", "d"]).reset_index(drop=True)
    print("rows", len(B), "tickers", B.ticker.nunique(), "sessions", B.d.nunique(), f"{time.time()-t0:.0f}s", flush=True)
    g = B.groupby("ticker", sort=False)
    pc = g.close.shift(1)
    tr = pd.concat([(B.high - B.low).abs(), (B.high - pc).abs(), (B.low - pc).abs()], axis=1).max(axis=1)
    B["atr_14"] = tr.groupby(B.ticker, sort=False).transform(lambda s: s.ewm(alpha=1 / 14, adjust=False).mean())
    delta = g.close.diff(); up = delta.clip(lower=0); dn = (-delta).clip(lower=0)
    ru = up.groupby(B.ticker, sort=False).transform(lambda s: s.ewm(alpha=1 / 14, adjust=False, min_periods=1).mean())
    rd = dn.groupby(B.ticker, sort=False).transform(lambda s: s.ewm(alpha=1 / 14, adjust=False, min_periods=1).mean())
    B["rsi_14"] = (100 - 100 / (1 + ru / rd.replace(0, 1e-10))).round(1)
    B["avg_vol_20d"] = g.volume.transform(lambda s: s.rolling(20, min_periods=1).mean())
    B["type"] = B.ticker.map(types)
    B.to_parquet(f"{OUTD}/bars_hist.parquet", index=False)
    print("written", f"{OUTD}/bars_hist.parquet", f"{time.time()-t0:.0f}s")


if __name__ == "__main__":
    main()
