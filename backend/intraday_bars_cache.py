"""Intraday bar cache built once from the Massive 1m store (2026-11-12, user "ki, gaakete").

Why: every intraday study on 2022-26 rebuilt 1H / 4H from 1m (~35 min each). This writes the regular-session bars once, with Wilder
RSI14, so later studies read them in seconds.

Source  /Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m/B/<sym>/<year>.parquet   (prod tickers + ETFs, 2022 → today; UTC ms)
Output  /Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m/{15m,1h,4h}/<sym>.parquet
        columns: day (YYYY-MM-DD, America/New_York), b (bin index in the day), open, high, low, close, volume, rsi14
Bins (regular session 09:30-16:00 ET, matching the hist intraday stores):
  15m  26 bins from 09:30 · 1h  7 bins from 09:30 (last 15:30-16:00) · 4h  2 bins: 09:30-13:30 and 13:30-16:00
RSI14 = Wilder (ewm alpha 1/14, adjust False) on bin closes from the symbol's first 2022 bar → the first ~2 weeks (1h) / ~7 days
(4h needs ~1 month) are warm-up. Validated against the hist 1H / 4H stores via the A store (research_out/rsi_coil_mtf_hold_v1,
rsi_coil_4h_v1 features.out: close match 1.0, RSI corr 1.0, mean |diff| 0.025).
Standalone CLI (never imported by the backend), --workers 4 by default.
Incremental: a symbol is touched only when one of its 1m year files is newer than its cached file; then only the days from the last
cached day are rebuilt and appended (full rebuild if older history changed or the overlap day disagrees). No fork, no subprocess.
Nightly from update_all.sh right after the 1m archive top-up (2026-11-22, user "1 gaakete").
usage:  nice -n 15 backend/.venv/bin/python backend/intraday_bars_cache.py [--only AMD,AAPL] [--force]"""
import argparse, os, sys, time
from multiprocessing import Pool
import numpy as np
import pandas as pd

SRC = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m/B"
DST = "/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m"
TFS = {"15m": 15, "1h": 60, "4h": None}


def rsi14(c):
    d = np.diff(c, prepend=np.nan); up = pd.Series(np.where(d > 0, d, 0.0)); dn = pd.Series(np.where(d < 0, -d, 0.0))
    return (100 - 100 / (1 + up.ewm(alpha=1 / 14, adjust=False).mean() / dn.ewm(alpha=1 / 14, adjust=False).mean())).to_numpy()


def _bars(x: pd.DataFrame) -> dict:
    """1m frame (t ms UTC, o h l c v) → regular-session bars per TF, WITHOUT rsi14."""
    ts = pd.to_datetime(x.t, unit="ms", utc=True).dt.tz_convert("America/New_York"); mins = (ts.dt.hour * 60 + ts.dt.minute).to_numpy()
    k = (mins >= 570) & (mins < 960)
    base = pd.DataFrame({"day": ts.dt.strftime("%Y-%m-%d").to_numpy()[k], "m": mins[k] - 570,
                         "o": x.o.to_numpy()[k], "h": x.h.to_numpy()[k], "l": x.l.to_numpy()[k], "c": x.c.to_numpy()[k], "v": x.v.to_numpy()[k]})
    out = {}
    for tf, w in TFS.items():
        b = base.assign(b=(base.m // w) if w else (base.m >= 240).astype(int))
        out[tf] = b.groupby(["day", "b"], sort=True).agg(open=("o", "first"), high=("h", "max"), low=("l", "min"), close=("c", "last"), volume=("v", "sum")).reset_index()
    return out


def _read_1m(sym: str, files) -> pd.DataFrame:
    return pd.concat([pd.read_parquet(f"{SRC}/{sym}/{f}", columns=["t", "o", "h", "l", "c", "v"]) for f in files]).sort_values("t").drop_duplicates("t")


def _with_rsi(g: pd.DataFrame) -> pd.DataFrame:
    g = g.reset_index(drop=True); g["rsi14"] = np.round(rsi14(g.close.to_numpy(float)), 2); return g


def build(sym: str) -> dict:
    files = sorted(f for f in os.listdir(f"{SRC}/{sym}") if f.endswith(".parquet"))
    return {tf: _with_rsi(g) for tf, g in _bars(_read_1m(sym, files)).items()}


def append(sym: str, cache_m: float):
    """Nightly fast path (2026-11-22): re-read only the 1m year files from the last cached day's year, rebuild the days
    >= the last cached day, and append. Returns None (→ caller does a full build) when it cannot be proven identical:
      * a 1m year file OLDER than the last cached year changed after the cache (split re-fetch rewrites history), or
      * the re-built last cached day does not match the cache bar-for-bar (basis change inside the current year).
    RSI is recomputed over the whole series, so the result equals a full build."""
    old = {tf: pd.read_parquet(f"{DST}/{tf}/{sym}.parquet") for tf in TFS}
    last = min(o.day.iloc[-1] for o in old.values()) if all(len(o) for o in old.values()) else None
    if last is None:
        return None
    files = sorted(f for f in os.listdir(f"{SRC}/{sym}") if f.endswith(".parquet"))
    ly = int(last[:4])
    if any(int(f[:4]) < ly and os.path.getmtime(f"{SRC}/{sym}/{f}") > cache_m for f in files):
        return None
    new = _bars(_read_1m(sym, [f for f in files if int(f[:4]) >= ly]))
    out = {}
    for tf, o in old.items():
        n = new[tf]; n = n[n.day >= last]
        ov_o = o[o.day == last][["day", "b", "open", "high", "low", "close", "volume"]].reset_index(drop=True)
        ov_n = n[n.day == last].reset_index(drop=True)
        if len(ov_o) != len(ov_n) or not np.allclose(ov_o[["open", "high", "low", "close", "volume"]].to_numpy(float),
                                                     ov_n[["open", "high", "low", "close", "volume"]].to_numpy(float), rtol=1e-9, atol=1e-9):
            return None
        out[tf] = _with_rsi(pd.concat([o[o.day < last].drop(columns="rsi14"), n], ignore_index=True))
    return out


def process(job):
    """One symbol → 'skip' | 'append' | 'full' | 'none' | 'FAIL <msg>'. Writes atomically (tmp + replace) per TF."""
    s, force = job
    try:
        srcf = [f for f in os.listdir(f"{SRC}/{s}") if f.endswith(".parquet")] if os.path.isdir(f"{SRC}/{s}") else []
        src_m = max((os.path.getmtime(f"{SRC}/{s}/{f}") for f in srcf), default=0)
        if not src_m:
            return "none"
        have = all(os.path.exists(f"{DST}/{tf}/{s}.parquet") for tf in TFS)
        cache_m = min(os.path.getmtime(f"{DST}/{tf}/{s}.parquet") for tf in TFS) if have else 0
        if not force and have and cache_m >= src_m:
            return "skip"
        res = append(s, cache_m) if (have and not force) else None
        kind = "append" if res is not None else "full"
        for tf, g in (res if res is not None else build(s)).items():
            tmp = f"{DST}/{tf}/{s}.parquet.tmp"; g.to_parquet(tmp, index=False); os.replace(tmp, f"{DST}/{tf}/{s}.parquet")
        return kind
    except Exception as e:
        return f"FAIL {s}: {e}"


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--only", default=""); ap.add_argument("--force", action="store_true")
    ap.add_argument("--workers", type=int, default=4); a = ap.parse_args()
    syms = [s.strip().upper() for s in a.only.split(",") if s.strip()] or sorted(os.listdir(SRC))
    for tf in TFS:
        os.makedirs(f"{DST}/{tf}", exist_ok=True)
    t0 = time.time(); cnt = {"skip": 0, "append": 0, "full": 0, "none": 0, "fail": 0}
    jobs = [(s, a.force) for s in syms]
    it = Pool(a.workers).imap_unordered(process, jobs, chunksize=16) if a.workers > 1 else map(process, jobs)
    for i, r in enumerate(it, 1):
        if r.startswith("FAIL"):
            cnt["fail"] += 1; print(r, flush=True)
        else:
            cnt[r] += 1
        if i % 500 == 0:
            print(f"[{time.time() - t0:5.0f}s] {i}/{len(syms)} {cnt}", flush=True)
    print(f"[{time.time() - t0:5.0f}s] DONE built {cnt['append'] + cnt['full']} (appended {cnt['append']}, full {cnt['full']}) "
          f"skipped {cnt['skip']} failed {cnt['fail']} of {len(syms)}", flush=True)
    return 1 if cnt["fail"] > max(20, len(syms) // 100) else 0


if __name__ == "__main__":
    sys.exit(main())
