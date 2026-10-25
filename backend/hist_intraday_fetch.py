"""Raw 1H and 15m history for the 20-year series (2026-10-26, user "ki gaakete samive" — download while the Advanced plan
is active; building intraday signal DBs on it is a later decision).

For every series of the 20-year DB (research_out/hist_1d_v1 bars_hist.parquet, >= 60 liquid days) fetch Massive
aggregates for its own date span (symbol = `sym`; a reused symbol's older series gets its own span), split-adjusted,
all sessions as returned by the API (pre/post-market included — filter at build time). One parquet per series:
  /Volumes/QUANT_RESEARCH/source_data/massive/intraday_hist/{1h,15m}/<series>.parquet  (t = UTC ms, o h l c v vw n)
Resumable (existing files are skipped). Network-bound: threads, no heavy CPU.
usage: .venv/bin/python hist_intraday_fetch.py [1h|15m|both] [--threads 16]
"""
from __future__ import annotations

import os, sys, time
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import requests
from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))
KEY = os.environ["MASSIVE_API_KEY"]
HIST = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist.parquet"
OUT = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_hist"
TF = {"1h": (1, "hour"), "15m": (15, "minute")}
S = requests.Session()


def _get(url):
    for k in range(8):
        try:
            r = S.get(url, timeout=120)
            if r.status_code == 429:
                time.sleep(2 + 3 * k); continue
            r.raise_for_status(); return r.json()
        except Exception as e:
            err = e; time.sleep(2 + 3 * k)
    raise RuntimeError(str(err)[:120])


def one(task):
    tf, series, sym, d0, d1 = task
    path = f"{OUT}/{tf}/{series}.parquet"
    if os.path.exists(path):
        return "skip", 0
    m, unit = TF[tf]
    url = f"https://api.massive.com/v2/aggs/ticker/{sym}/range/{m}/{unit}/{d0}/{d1}?adjusted=true&sort=asc&limit=50000&apiKey={KEY}"
    rows = []
    try:
        while url:
            js = _get(url); rows += js.get("results") or []
            nxt = js.get("next_url"); url = f"{nxt}&apiKey={KEY}" if nxt else None
    except Exception as e:
        return f"ERR {e}", 0
    df = pd.DataFrame(rows, columns=["t", "o", "h", "l", "c", "v", "vw", "n"]) if rows else pd.DataFrame(columns=["t", "o", "h", "l", "c", "v", "vw", "n"])
    df.to_parquet(path + ".tmp", index=False); os.replace(path + ".tmp", path)
    return "ok", len(df)


def main(tfs, threads):
    B = pd.read_parquet(HIST, columns=["ticker", "sym", "d", "close", "avg_vol_20d"])
    liq = (B.close >= 8) & (B.close * B.avg_vol_20d >= 3e6)
    keep = liq.groupby(B.ticker).sum(); keep = keep.index[keep >= 60]
    span = B[B.ticker.isin(keep)].groupby("ticker").agg(sym=("sym", "first"), d0=("d", "min"), d1=("d", "max"))
    for tf in tfs:
        os.makedirs(f"{OUT}/{tf}", exist_ok=True)
        tasks = [(tf, s, r.sym, r.d0, r.d1) for s, r in span.iterrows()]
        t0 = time.time(); st = {}; bars = 0
        with ThreadPoolExecutor(threads) as ex:
            for k, (s, n) in enumerate(ex.map(one, tasks)):
                key = s.split()[0]; st[key] = st.get(key, 0) + 1; bars += n
                if key == "ERR": print(tasks[k][1], s, flush=True)
                if k % 250 == 0:
                    print(f"[{(time.time()-t0)/60:6.1f} min] {tf} {k+1}/{len(tasks)} {st} bars {bars:,}", flush=True)
        print(f"{tf} done {st} bars {bars:,} in {(time.time()-t0)/60:.1f} min", flush=True)


if __name__ == "__main__":
    a = sys.argv[1:]
    which = a[0] if a and not a[0].startswith("--") else "both"
    thr = int(a[a.index("--threads") + 1]) if "--threads" in a else 16
    main(["1h", "15m"] if which == "both" else [which], thr)
