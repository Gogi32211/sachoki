"""Nightly top-up of the research archives (2026-10-29, user: "1m ukve gamis ganaxlebashi rom sheviyvanot?").

1. grouped daily  → /Volumes/QUANT_RESEARCH/source_data/massive/grouped_daily_1d/YYYY-MM-DD.json.gz
   (hist_backfill_fetch.fetch, idempotent) from the day after the last file through YESTERDAY (ET) — a session is never
   stored while it is still trading.
2. 1-minute       → intraday_1m/B/<ticker>/<year>.parquet for every production-DB ticker (+ the 24 ETFs) and
   intraday_1m/C/<symbol>/<year>.parquet for the census symbols that are still trading (last bar ≤ 10 days old):
   · the year file is topped up from its last stored DATE (re-fetched whole, so a partly stored day is completed)
     through yesterday, de-duplicated on t, atomic replace;
   · a ticker new to the production DB gets its full 2022 → yesterday history (hist_1m_fetch year tasks);
   · a ticker with a split executed after its last stored bar is re-fetched completely (all years), because Massive's
     adjusted=true bars are adjusted as of the download day — mixing old and new downloads would leave a basis seam.
Works on Stocks Starter (5 years of history, minute aggregates, unlimited calls). Non-fatal in update_all.sh.
usage: .venv/bin/python m1_daily_update.py [--threads 16] [--no-grouped] [--no-1m] [--no-wait] [--wait-max 30]"""
from __future__ import annotations

import os, sys, time, glob, shutil, datetime
from concurrent.futures import ThreadPoolExecutor

import pandas as pd

import hist_1m_fetch as H
import hist_backfill_fetch as G

def _last_complete() -> str:
    """Last New York date whose session is fully over, extended hours included (the 1m files hold pre / post market up to
    20:00 ET). 2026-11-11 (user "ki, gaaswore"): this was always "yesterday (ET)", but the nightly step runs ~07:40 Tbilisi
    = ~22:40 ET (winter) / ~23:40 ET (summer), after the day's post-market, so the archive lagged the 1D DB by one session.
    Now: today (ET) once it is past 20:15 ET, else yesterday — a session is still never stored while it is trading."""
    import zoneinfo
    now = datetime.datetime.now(zoneinfo.ZoneInfo("America/New_York"))
    d = now.date() if (now.hour, now.minute) >= (20, 15) else now.date() - datetime.timedelta(days=1)
    return d.isoformat()


def _wait_post_market(max_min: int = 30) -> None:
    """2026-12-11 (user "ki, gadaitane"): after the 12-09 nightly speedups this step started at 19:56 ET — 19 min before the
    20:15 cut-off of _last_complete — so the 12-10 session was skipped and 1m / bars_from_1m / the TZ 4H·1H arrows lagged a
    day. update_all.sh now runs the step later (after the lake); as a guard, if it still starts on a weekday between 16:00 and
    20:15 ET and the cut-off is ≤ max_min away, wait for it. Further away → no wait, yesterday as before (never a trading day)."""
    import zoneinfo
    now = datetime.datetime.now(zoneinfo.ZoneInfo("America/New_York"))
    cut = now.replace(hour=20, minute=15, second=0, microsecond=0)
    if now.weekday() < 5 and now.hour >= 16 and now < cut and (cut - now).total_seconds() <= max_min * 60:
        s = (cut - now).total_seconds() + 30
        print(f"waiting {s / 60:.0f} min for the 20:15 ET post-market cut-off (else today's session would be skipped)", flush=True)
        time.sleep(s)


def grouped(last: str) -> dict:
    have = sorted(f[:10] for f in os.listdir(G.OUT) if f.endswith(".json.gz"))
    d = datetime.date.fromisoformat(have[-1]) + datetime.timedelta(days=1); out = {}
    while d.isoformat() <= last:
        if d.weekday() < 5:
            _, s = G.fetch(d.isoformat()); out[d.isoformat()] = s
        d += datetime.timedelta(days=1)
    return out


def _splits_since(d0: str) -> dict:
    """{ticker: latest execution_date} of splits executed on/after d0."""
    url = f"https://api.massive.com/v3/reference/splits?execution_date.gte={d0}&limit=1000&apiKey={H.KEY}"; out = {}
    while url:
        js = H._get(url)
        for r in js.get("results") or []:
            out[r["ticker"]] = max(out.get(r["ticker"], ""), r.get("execution_date", ""))
        nxt = js.get("next_url"); url = f"{nxt}&apiKey={H.KEY}" if nxt else None
    return out


def _fetch(sym: str, d0: str, d1: str) -> pd.DataFrame:
    url = f"https://api.massive.com/v2/aggs/ticker/{sym}/range/1/minute/{d0}/{d1}?adjusted=true&sort=asc&limit=50000&apiKey={H.KEY}"
    rows = []
    while url:
        js = H._get(url); rows += js.get("results") or []
        nxt = js.get("next_url"); url = f"{nxt}&apiKey={H.KEY}" if nxt else None
    return pd.DataFrame(rows, columns=H.COLS) if rows else pd.DataFrame(columns=H.COLS)


def _last_day(path: str) -> str | None:
    try:
        t = pd.read_parquet(path, columns=["t"]).t
        return None if t.empty else pd.to_datetime(t.max(), unit="ms", utc=True).tz_convert("America/New_York").strftime("%Y-%m-%d")
    except Exception:
        return None


def top_up(task) -> tuple[str, int]:
    """task = (part, ticker, last_day_ET). Tops up the current year file (and a year rollover)."""
    part, tk, last = task
    dd = f"{H.OUT}/{part}/{tk}"; years = sorted(int(os.path.basename(f)[:4]) for f in glob.glob(f"{dd}/*.parquet"))
    n = 0
    try:
        y0 = years[-1]
        for y in range(y0, int(last[:4]) + 1):
            path = f"{dd}/{y}.parquet"
            start = (_last_day(path) or f"{y}-01-01") if os.path.exists(path) else f"{y}-01-01"
            end = min(last, f"{y}-12-31")
            if start > end: continue
            new = _fetch(tk, start, end)
            old = pd.read_parquet(path) if os.path.exists(path) else pd.DataFrame(columns=H.COLS)
            df = pd.concat([old, new]).drop_duplicates("t", keep="last").sort_values("t") if len(new) else old
            df.to_parquet(path + ".tmp", index=False, compression="zstd"); os.replace(path + ".tmp", path); n += len(new)
        return "ok", n
    except Exception as e:
        return f"ERR {str(e)[:80]}", 0


def refetch(task) -> tuple[str, int]:
    """task = (part, ticker, d0, last): (re)write every year file from d0 to last (new ticker or a split)."""
    part, tk, d0, last = task
    dd = f"{H.OUT}/{part}/{tk}"
    tmp = dd + ".refetch"; shutil.rmtree(tmp, ignore_errors=True); n = 0
    try:
        for (_, _, sym, a, b) in H.year_tasks(part, tk, tk, d0, last):
            df = _fetch(sym, a, b); os.makedirs(tmp, exist_ok=True)
            df.to_parquet(f"{tmp}/{a[:4]}.parquet", index=False, compression="zstd"); n += len(df)
        shutil.rmtree(dd, ignore_errors=True); os.replace(tmp, dd)
        return "ok", n
    except Exception as e:
        shutil.rmtree(tmp, ignore_errors=True); return f"ERR {str(e)[:80]}", 0


def main():
    a = sys.argv[1:]; thr = int(a[a.index("--threads") + 1]) if "--threads" in a else 16
    if "--no-wait" not in a:
        _wait_post_market(int(a[a.index("--wait-max") + 1]) if "--wait-max" in a else 30)
    last = _last_complete(); t0 = time.time()
    if "--no-grouped" not in a:
        g = grouped(last); print("grouped daily:", g or "up to date", flush=True)
    if "--no-1m" in a:
        return
    import duckdb
    prod = [r[0] for r in duckdb.connect(H.PDB, read_only=True).execute("SELECT DISTINCT ticker FROM bars ORDER BY 1").fetchall()]
    prod = sorted(set(prod) | set(H.ETFS))
    # live census symbols (C): last stored bar within 10 days
    live_c = []
    for dd in glob.glob(f"{H.OUT}/C/*"):
        ys = sorted(glob.glob(f"{dd}/*.parquet"))
        ld = _last_day(ys[-1]) if ys else None
        if ld and (datetime.date.fromisoformat(last) - datetime.date.fromisoformat(ld)).days <= 10:
            live_c.append(os.path.basename(dd))
    # splits of the last 30 days (a series downloaded before its split is re-fetched completely)
    split = _splits_since((datetime.date.fromisoformat(last) - datetime.timedelta(days=30)).isoformat())
    tops, full = [], []
    for part, tks in (("B", prod), ("C", live_c)):
        for tk in tks:
            dd = f"{H.OUT}/{part}/{tk}"
            if not glob.glob(f"{dd}/*.parquet"):
                if part == "B": full.append((part, tk, "2022-01-01", last))
                continue
            if tk in split:
                ys = sorted(glob.glob(f"{dd}/*.parquet"))
                dl = datetime.date.fromtimestamp(os.path.getmtime(ys[0])).isoformat()      # when the oldest year file was downloaded
                if split[tk] > dl:      # split executed after that download → the stored bars are on the old basis: re-fetch all years
                    full.append((part, tk, f"{os.path.basename(ys[0])[:4]}-01-01", last)); continue
            tops.append((part, tk, last))
    print(f"1m: top-up {len(tops)} · full (new / split) {len(full)} · through {last}", flush=True)
    st = {}; bars = 0
    with ThreadPoolExecutor(thr) as ex:
        for (s, nb), t in zip(ex.map(top_up, tops), tops):
            k = s.split()[0]; st[k] = st.get(k, 0) + 1; bars += nb
            if k == "ERR": print("  ERR", t[1], s, flush=True)
        for (s, nb), t in zip(ex.map(refetch, full), full):
            k = "full_" + s.split()[0]; st[k] = st.get(k, 0) + 1; bars += nb
            if s.startswith("ERR"): print("  ERR full", t[1], s, flush=True)
    print(f"1m done {st} new bars {bars:,} in {(time.time()-t0)/60:.1f} min", flush=True)
    if st.get("ERR", 0) + st.get("full_ERR", 0) > 0.02 * max(len(tops) + len(full), 1):
        sys.exit(1)


if __name__ == "__main__":
    main()
