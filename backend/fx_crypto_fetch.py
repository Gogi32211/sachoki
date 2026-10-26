"""Metals + crypto history (2026-10-26, user: "chamotvirte oqro vercxli spilenzi platiniumi paladiumi … cripto ziritadi oceuli").

Two sources, one store /Volumes/QUANT_RESEARCH/source_data/massive/fx_crypto/<tf>/<name>.parquet (t = UTC ms, o h l c v vw n):
  spot  — Massive Currencies (free Basic tier on our key: ~2 years, minute aggregates, 5 requests / minute → throttled):
          C:XAUUSD, C:XAGUSD (the only metals in the forex feed) and the top crypto pairs X:<COIN>USD
  etf   — metal ETFs through the Stocks plan (Advanced this month: 20 years; Starter later: 5 years rolling):
          GLD IAU SLV PPLT PALL CPER DBB GDX GDXJ SIL COPX
Resumable (existing files skipped). Research / context data only — nothing reads it yet.
usage: .venv/bin/python fx_crypto_fetch.py [spot|etf|both]
"""
from __future__ import annotations

import os, sys, time
from datetime import date, timedelta

import pandas as pd
import requests
from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))
KEY = os.environ["MASSIVE_API_KEY"]
OUT = "/Volumes/QUANT_RESEARCH/source_data/massive/fx_crypto"
SPOT = ["C:XAUUSD", "C:XAGUSD"] + [f"X:{c}USD" for c in ("BTC", "ETH", "SOL", "XRP", "BNB", "DOGE", "ADA", "AVAX", "LINK", "DOT",
                                                       "LTC", "BCH", "TRX", "POL", "SHIB", "UNI", "XLM", "ATOM", "ETC", "NEAR",
                                                       "SUI", "TON", "APT", "HBAR")]
ETF = ["GLD", "IAU", "SLV", "PPLT", "PALL", "CPER", "DBB", "GDX", "GDXJ", "SIL", "COPX"]
TF = {"1d": (1, "day"), "1h": (1, "hour"), "15m": (15, "minute")}
_last = [0.0]


def _get(url, throttle):
    for k in range(10):
        if throttle:                                      # free Currencies tier: 5 requests / minute
            wait = 12.5 - (time.time() - _last[0])
            if wait > 0: time.sleep(wait)
            _last[0] = time.time()
        r = requests.get(url, timeout=120)
        if r.status_code == 429:
            time.sleep(15 + 5 * k); continue
        r.raise_for_status(); return r.json()
    raise RuntimeError("rate-limited")


def fetch(ticker, tf, d0, d1, throttle):
    name = ticker.replace(":", "_"); path = f"{OUT}/{tf}/{name}.parquet"
    if os.path.exists(path):
        return "skip", 0
    m, unit = TF[tf]; rows = []
    url = f"https://api.massive.com/v2/aggs/ticker/{ticker}/range/{m}/{unit}/{d0}/{d1}?adjusted=true&sort=asc&limit=50000&apiKey={KEY}"
    while url:
        js = _get(url, throttle)
        if js.get("status") not in ("OK", "DELAYED"):
            return f"status {js.get('status')} {str(js.get('message'))[:60]}", 0
        rows += js.get("results") or []
        nxt = js.get("next_url"); url = f"{nxt}&apiKey={KEY}" if nxt else None
    df = pd.DataFrame(rows, columns=["t", "o", "h", "l", "c", "v", "vw", "n"])
    df.to_parquet(path + ".tmp", index=False); os.replace(path + ".tmp", path)
    return "ok", len(df)


def main(which):
    for tf in TF: os.makedirs(f"{OUT}/{tf}", exist_ok=True)
    today = date.today().isoformat()
    jobs = []
    if which in ("etf", "both"):
        jobs += [(t, tf, "2003-09-01", today, False) for t in ETF for tf in TF]
    if which in ("spot", "both"):
        d0 = (date.today() - timedelta(days=730)).isoformat()
        jobs += [(t, tf, d0, today, True) for t in SPOT for tf in TF]
    t0 = time.time()
    for k, (t, tf, d0, d1, thr) in enumerate(jobs):
        try:
            s, n = fetch(t, tf, d0, d1, thr)
        except Exception as e:
            s, n = f"ERR {str(e)[:80]}", 0
        print(f"[{(time.time()-t0)/60:5.1f} min] {k+1}/{len(jobs)} {t:10s} {tf:4s} {s} {n:,}", flush=True)


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "both")
