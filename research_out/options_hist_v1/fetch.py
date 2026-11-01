"""OPTIONS_HIST_V1 — download ~2 years of DAILY option bars for the ~500 most liquid underlyings before the Massive
Options subscription ends (user 2026-11-01: "(b) ... ki chamotvirte").

Why now: the plan serves a ROLLING ~2-year window (2024-11-01 OK, 2024-10-15 NOT_AUTHORIZED on 2026-11-01), so the
oldest day is lost every day, and the subscription is cancelled before 2026-12-29. No study here — data only.

Universe   top 500 by median daily $ volume 2026-05-01 → (1D store, close >= $5, >= 100 sessions); ETFs included.
Contracts  /v3/reference/options/contracts, expired + active, expiration >= 2024-11-01; strikes kept within
           [0.6 x the underlying's lowest low, 1.6 x its highest high] since 2024-11-01 (far strikes trade ~nothing).
Bars       /v2/aggs/ticker/{O:...}/range/1/day/{from}/{to} (OHLC, volume, vwap, trades). No IV / OI in this feed —
           IV is computed later from the bars + the underlying.
Output     /Volumes/QUANT_RESEARCH/source_data/options_daily/{UNDERLYING}.parquet (+ _contracts/{U}.parquet),
           written atomically; an existing file = done (resume-safe). Progress → fetch.out, summary → summary.json.
known_from the trade date itself (end-of-day bar); a study must join on the NEXT session.
CLI: backend/.venv/bin/python research_out/options_hist_v1/fetch.py [--limit N] [--only T1,T2]
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date

import pandas as pd
import requests

ROOT = "/Users/sachoki/Desktop/sachoki-desktop"
sys.path.insert(0, os.path.join(ROOT, "backend"))
from dotenv import load_dotenv  # noqa: E402

load_dotenv(os.path.join(ROOT, "backend", ".env"))
KEY = os.environ["MASSIVE_API_KEY"]
BASE = os.environ.get("MASSIVE_BASE", "https://api.massive.com")
OUT = "/Volumes/QUANT_RESEARCH/source_data/options_daily"
HERE = os.path.dirname(os.path.abspath(__file__))
START = "2024-11-01"
N_UNDER = 500
WORKERS = 24
_tls = threading.local()


def _sess():
    if not hasattr(_tls, "s"):
        _tls.s = requests.Session()
    return _tls.s


def _get(url, params, tries=6):
    for i in range(tries):
        try:
            r = _sess().get(url, params={**params, "apiKey": KEY}, timeout=40)
            if r.status_code == 429 or r.status_code >= 500:
                time.sleep(min(60, 2 ** i)); continue
            return r.json()
        except Exception:
            time.sleep(min(60, 2 ** i))
    return {"status": "FAILED"}


def universe() -> pd.DataFrame:
    import duckdb
    from studio.db import tf_db_path
    con = duckdb.connect(tf_db_path("1d"), read_only=True)
    try:
        u = con.execute("""
            WITH b AS (SELECT ticker, CAST(date AS DATE) d, any_value(close) c, any_value(volume) v FROM bars
                       WHERE date >= DATE '2026-05-01' GROUP BY ticker, date)
            SELECT ticker, median(c*v) adv, median(c) px, count(*) n FROM b GROUP BY ticker
            HAVING n >= 100 AND median(c) >= 5 ORDER BY adv DESC LIMIT ?""", [N_UNDER]).df()
        rng = con.execute(f"""SELECT ticker, min(low) lo, max(high) hi FROM bars WHERE date >= DATE '{START}'
                              GROUP BY ticker""").df()
    finally:
        con.close()
    return u.merge(rng, on="ticker", how="left")


def contracts(u: str) -> list[dict]:
    rows = []
    for expired in ("true", "false"):
        url, p = f"{BASE}/v3/reference/options/contracts", {"underlying_ticker": u, "expired": expired,
                                                          "expiration_date.gte": START, "limit": 1000}
        while url:
            r = _get(url, p)
            rows += r.get("results") or []
            url, p = r.get("next_url"), {}
    seen, out = set(), []
    for c in rows:
        if c["ticker"] not in seen:
            seen.add(c["ticker"]); out.append(c)
    return out


def bars(c: dict, to: str) -> list[dict]:
    r = _get(f"{BASE}/v2/aggs/ticker/{c['ticker']}/range/1/day/{START}/{to}", {"limit": 50000, "adjusted": "false"})
    out = []
    for b in r.get("results") or []:
        out.append({"contract": c["ticker"], "type": c["contract_type"][0], "strike": float(c["strike_price"]),
                    "expiration": c["expiration_date"], "date": date.fromtimestamp(b["t"] / 1000).isoformat(),
                    "o": b.get("o"), "h": b.get("h"), "l": b.get("l"), "c": b.get("c"), "v": b.get("v"),
                    "vw": b.get("vw"), "n": b.get("n")})
    return out


def one(row, to: str, pool) -> dict:
    u = row.ticker
    dst = os.path.join(OUT, f"{u}.parquet")
    if os.path.exists(dst):
        return {"ticker": u, "skipped": True}
    t0 = time.time()
    cs = contracts(u)
    lo, hi = float(row.lo or 0), float(row.hi or 1e12)
    keep = [c for c in cs if 0.6 * lo <= float(c.get("strike_price") or 0) <= 1.6 * hi and c.get("shares_per_contract", 100) == 100]
    os.makedirs(os.path.join(OUT, "_contracts"), exist_ok=True)
    pd.DataFrame(cs).to_parquet(os.path.join(OUT, "_contracts", f"{u}.parquet"), index=False)
    rows = []
    for res in pool.map(lambda c: bars(c, to), keep):
        rows += res
    df = pd.DataFrame(rows)
    tmp = dst + ".tmp"
    df.to_parquet(tmp, index=False)
    os.replace(tmp, dst)
    return {"ticker": u, "contracts": len(cs), "kept": len(keep), "traded": int(df["contract"].nunique()) if len(df) else 0,
            "rows": len(df), "secs": round(time.time() - t0, 1)}


def main():
    args = sys.argv[1:]
    lim = int(args[args.index("--limit") + 1]) if "--limit" in args else None
    only = args[args.index("--only") + 1].split(",") if "--only" in args else None
    os.makedirs(OUT, exist_ok=True)
    u = universe()
    u.to_csv(os.path.join(HERE, "universe.csv"), index=False)
    if only:
        u = u[u.ticker.isin(only)]
    if lim:
        u = u.head(lim)
    to = date.today().isoformat()
    summ_p = os.path.join(HERE, "summary.json")
    summ = json.load(open(summ_p)) if os.path.exists(summ_p) else {}
    print(f"{time.strftime('%H:%M:%S')} start: {len(u)} underlyings, window {START} → {to}, {WORKERS} workers", flush=True)
    with ThreadPoolExecutor(WORKERS) as pool:
        for i, row in enumerate(u.itertuples(), 1):
            try:
                s = one(row, to, pool)
            except Exception as e:
                s = {"ticker": row.ticker, "error": f"{type(e).__name__}: {e}"[:200]}
            if not s.get("skipped"):
                summ[row.ticker] = s
                json.dump(summ, open(summ_p, "w"), indent=0)
            print(f"{time.strftime('%H:%M:%S')} [{i}/{len(u)}] {json.dumps(s)}", flush=True)
    print(f"{time.strftime('%H:%M:%S')} DONE", flush=True)


if __name__ == "__main__":
    main()
