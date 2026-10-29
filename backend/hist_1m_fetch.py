"""1-minute history while the Massive Advanced plan is active (2026-10-26, user "ki, daiwye A + B ertad"; plan ends 2026-11-03).

A  the 20-year series of research_out/hist_1d_v1 (bars_hist.parquet, the same 8,585 liquid series as intraday_hist/15m,
   delisted and reused symbols included) + the 24 ETFs, each over its own span, 2003-09 .. 2021-12
B  every ticker of the production DB (data/studio_analytics.duckdb), 2022-01-01 .. today
All sessions as returned (pre/post-market included — filter at build time), split-adjusted. One parquet per series per
calendar year (keeps memory per task small): /Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m/{A,B}/<series>/<year>.parquet
(t = UTC ms, o h l c v vw n; zstd). Resumable: existing year files are skipped; an empty year is written as an empty file.
C  liquid 2022-26 symbols missing from the production DB (research_out/survivor_2022_26_v1/census.csv)
usage: .venv/bin/python hist_1m_fetch.py [A|B|AB|C] [--threads 16]
"""
from __future__ import annotations

import os, sys, time, datetime
from concurrent.futures import ThreadPoolExecutor

import duckdb
import pandas as pd
import requests
from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))
KEY = os.environ["MASSIVE_API_KEY"]
HIST = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist.parquet"
OUT = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m"
PDB = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "studio_analytics.duckdb")
ETFS = ["DIA", "GLD", "HYG", "IWM", "KRE", "QQQ", "SMH", "SPY", "TLT", "VIXY", "VXX", "XBI", "XHB", "XLB", "XLC", "XLE", "XLF",
        "XLI", "XLK", "XLP", "XLRE", "XLU", "XLV", "XLY"]
COLS = ["t", "o", "h", "l", "c", "v", "vw", "n"]
S = requests.Session()


def _get(url):
    err = None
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
    part, series, sym, d0, d1 = task
    path = f"{OUT}/{part}/{series}/{d0[:4]}.parquet"
    if os.path.exists(path):
        return "skip", 0
    url = f"https://api.massive.com/v2/aggs/ticker/{sym}/range/1/minute/{d0}/{d1}?adjusted=true&sort=asc&limit=50000&apiKey={KEY}"
    rows = []
    try:
        while url:
            js = _get(url); rows += js.get("results") or []
            nxt = js.get("next_url"); url = f"{nxt}&apiKey={KEY}" if nxt else None
    except Exception as e:
        return f"ERR {e}", 0
    os.makedirs(os.path.dirname(path), exist_ok=True)
    df = pd.DataFrame(rows, columns=COLS) if rows else pd.DataFrame(columns=COLS)
    df.to_parquet(path + ".tmp", index=False, compression="zstd"); os.replace(path + ".tmp", path)
    return "ok", len(df)


def year_tasks(part, series, sym, d0, d1):
    out = []
    for y in range(int(d0[:4]), int(d1[:4]) + 1):
        a = max(d0, f"{y}-01-01"); b = min(d1, f"{y}-12-31")
        if a <= b: out.append((part, series, sym, a, b))
    return out


def tasks_A():
    B = pd.read_parquet(HIST, columns=["ticker", "sym", "d", "close", "avg_vol_20d"])
    liq = (B.close >= 8) & (B.close * B.avg_vol_20d >= 3e6)
    keep = liq.groupby(B.ticker).sum(); keep = keep.index[keep >= 60]
    span = B[B.ticker.isin(keep)].groupby("ticker").agg(sym=("sym", "first"), d0=("d", "min"), d1=("d", "max"))
    T = []
    for s, r in span.iterrows():
        T += year_tasks("A", s, r.sym, r.d0, r.d1)
    for e in ETFS:
        T += year_tasks("A", f"ETF_{e}", e, "2003-09-10", "2021-12-31")
    return T


def tasks_B():
    tks = [r[0] for r in duckdb.connect(PDB, read_only=True).execute("SELECT DISTINCT ticker FROM bars ORDER BY 1").fetchall()]
    today = datetime.date.today().isoformat(); T = []
    for t in sorted(set(tks) | set(ETFS)):
        T += year_tasks("B", t, t, "2022-01-01", today)
    return T


CENSUS = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "research_out", "survivor_2022_26_v1", "census.csv")


def tasks_C():
    """C (2026-10-29, user "chamovwerot egec"): liquid CS/ADRC symbols of 2022-26 absent from the production DB (census.csv
    status MISSING: delisted / renamed / acquired names + live mid-caps outside the prod universe), each over its own grouped-daily span."""
    K = pd.read_csv(CENSUS, index_col=0); K = K[K.status == "MISSING"]; T = []
    for t, r in K.iterrows():
        T += year_tasks("C", t, t, r["first"], r["last"])
    return T


def run(tasks, threads, tag):
    t0 = time.time(); st = {}; bars = 0
    with ThreadPoolExecutor(threads) as ex:
        for k, (s, n) in enumerate(ex.map(one, tasks)):
            key = s.split()[0]; st[key] = st.get(key, 0) + 1; bars += n
            if key == "ERR": print(tasks[k][1], tasks[k][3], s, flush=True)
            if k % 1000 == 0:
                print(f"[{(time.time()-t0)/60:7.1f} min] {tag} {k+1}/{len(tasks)} {st} bars {bars:,}", flush=True)
    print(f"{tag} done {st} bars {bars:,} in {(time.time()-t0)/60:.1f} min", flush=True)


if __name__ == "__main__":
    a = sys.argv[1:]; which = a[0] if a and not a[0].startswith("--") else "AB"
    thr = int(a[a.index("--threads") + 1]) if "--threads" in a else 16
    if "A" in which:
        run(tasks_A(), thr, "A")
    if "B" in which:
        run(tasks_B(), thr, "B")
    if "C" in which:
        run(tasks_C(), thr, "C")
