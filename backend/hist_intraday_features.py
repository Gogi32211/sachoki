"""Intraday features for the 20-year history (2026-10-26, user: "es gavaketot pirvel rigshi" — the 31 Edge setups that
need 1H / 15m inputs).

Not a full intraday studio DB: only the columns edge_replay's intraday loaders read, computed with the PRODUCTION code
paths so they match the live intraday DBs:
  t_sig / z_sig  ← main.compute_all_signals(df, tf).sig_df.sig_name   (signal_engine)
  l_sig          ← WLNBB L1..L6 digits → "L" + ascending digits, else the priority-named wlnbb label (api_bar_signals)
  vol_bucket     ← wlnbb.vol_bucket
  bar_line5      ← analyzers.tz_wlnbb.signal_extraction.compute_line5 (1H only)
  rsi_14, cci_20 ← studio/enricher.py formulas (Wilder RSI; CCI with rolling mean |tp − sma|)
Session = regular hours 09:30-16:00 ET (the production 1h/15m DBs hold RTH only); 1H = 15m RTH resampled into 60-minute
bins anchored at 09:30 ET (production 1H bars start at :30). `date` = bar start in UTC, naive (production convention).

Input: /Volumes/QUANT_RESEARCH/source_data/massive/intraday_hist/15m/<series>.parquet (hist_intraday_fetch.py)
Output: /Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/{1h,15m,4h}/<series>.parquet, then `load` → hist_1h / hist_15m /
hist_4h.duckdb (4h = session-anchored 2 bars/day like production; v2 2026-10-26 adds high/low + 4h for phase 1b) (table bars: ticker = series id, date, features). Resumable.
usage: .venv/bin/python hist_intraday_features.py [compute|load|all] [--workers 4]
"""
from __future__ import annotations

import glob, os, sys, time
from multiprocessing import Pool

import numpy as np
import pandas as pd

from hist_build import era                       # HIST_ERA=fill → the symbols the app DB lacks (hist_build/fill_intraday.py)

SRC = f"{era.R1D}/intraday_src/15m" if era.FILL else "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_hist/15m"
OUT = era.HI
L_NAMES = ("FRI34", "FRI43", "FRI64", "BLUE", "CCI_READY", "CCI_0_RETEST_OK", "CCI_BLUE_TURN", "BE_UP", "BE_DN",
           "BO_UP", "BO_DN", "BX_UP", "BX_DN", "FUCHSIA_RL", "FUCHSIA_RH", "PRE_PUMP")


def rth_15m(raw: pd.DataFrame) -> pd.DataFrame:
    ts = pd.to_datetime(raw["t"], unit="ms", utc=True); et = ts.dt.tz_convert("America/New_York")
    mins = et.dt.hour * 60 + et.dt.minute
    m = (mins >= 570) & (mins < 960)
    df = pd.DataFrame({"open": raw.o.to_numpy(float), "high": raw.h.to_numpy(float), "low": raw.l.to_numpy(float),
                       "close": raw.c.to_numpy(float), "volume": raw.v.to_numpy(float)})[m.to_numpy()]
    df.index = ts[m]; df["_et"] = et[m].to_numpy(); return df


def to_tf(df15: pd.DataFrame, minutes: int) -> pd.DataFrame:
    """Session-anchored bins from 09:30 ET (60 → 7 bars/day like the production 1h DB; 240 → 2 bars/day like 4h)."""
    et = pd.DatetimeIndex(df15["_et"])
    mins = et.hour * 60 + et.minute
    b = (mins - 570) // minutes
    key = pd.Series(et.normalize().strftime("%Y-%m-%d")).to_numpy() + "|" + b.astype(str)
    g = df15.groupby(key, sort=False)
    out = pd.DataFrame({"open": g.open.first(), "high": g.high.max(), "low": g.low.min(), "close": g.close.last(),
                        "volume": g.volume.sum()})
    start = pd.Series(df15.index, index=key).groupby(level=0, sort=False).first()   # first 15m bar of each bin
    out.index = pd.DatetimeIndex(start.reindex(out.index).to_numpy())
    if out.index.tz is None: out.index = out.index.tz_localize("UTC")
    return out.sort_index()


def to_1h(df15: pd.DataFrame) -> pd.DataFrame:
    return to_tf(df15, 60)


def rsi_cci(df):
    c = df["close"]; d = c.diff(); up = d.clip(lower=0); dn = (-d).clip(lower=0)
    ru = up.ewm(alpha=1 / 14, adjust=False, min_periods=1).mean(); rd = dn.ewm(alpha=1 / 14, adjust=False, min_periods=1).mean()
    rsi = (100 - 100 / (1 + ru / rd.replace(0, 1e-10))).round(1)
    tp = (df["high"] + df["low"] + c) / 3.0; sma = tp.rolling(20, min_periods=1).mean()
    md = (tp - sma).abs().rolling(20, min_periods=1).mean()
    return rsi, ((tp - sma) / (0.015 * md.replace(0, 1e-10))).round(1)


def features(df: pd.DataFrame, sym: str, tf: str) -> pd.DataFrame:
    import main
    o = df[["open", "high", "low", "close", "volume"]]
    e = main.compute_all_signals(o, sym, tf)
    name = e.sig_df["sig_name"].astype(str).to_numpy() if len(e.sig_df) else np.full(len(o), "NONE")
    t_sig = np.where(np.char.startswith(name.astype(str), "T"), name, "")
    z_sig = np.where(np.char.startswith(name.astype(str), "Z"), name, "")
    w = e.wlnbb
    if len(w):
        digits = np.full(len(w), "", dtype=object)
        for k in range(1, 7):
            col = w.get(f"L{k}")
            if col is not None:
                digits = np.where(col.fillna(False).astype(bool).to_numpy(), digits + str(k), digits)
        named = np.full(len(w), "", dtype=object)
        for nm in L_NAMES:                                          # priority order: the first active name wins
            col = w.get(nm)
            if col is not None:
                named = np.where((named == "") & col.fillna(False).astype(bool).to_numpy(), nm, named)
        lsig = np.where(digits != "", np.char.add("L", digits.astype(str)), named)
        vb = w["vol_bucket"].astype(str).to_numpy() if "vol_bucket" in w else np.full(len(o), "")
    else:
        lsig = np.full(len(o), ""); vb = np.full(len(o), "")
    rsi, cci = rsi_cci(o)
    out = pd.DataFrame({"date": o.index.tz_convert("UTC").tz_localize(None), "open": o.open.to_numpy(), "high": o.high.to_numpy(),
                        "low": o.low.to_numpy(), "close": o.close.to_numpy(),
                        "volume": o.volume.to_numpy(), "t_sig": t_sig, "z_sig": z_sig, "l_sig": lsig, "vol_bucket": vb,
                        "rsi_14": rsi.to_numpy(), "cci_20": cci.to_numpy()})
    if tf in ("1h", "4h"):
        from analyzers.tz_wlnbb.signal_extraction import compute_line5
        l5 = o.copy(); compute_line5(l5); out["bar_line5"] = l5["bar_line5"].astype(str).to_numpy()
    return out


def _init():
    import logging, warnings
    logging.disable(logging.WARNING); warnings.filterwarnings("ignore")
    import main  # noqa: F401


def _one(path):
    series = os.path.basename(path)[:-8]
    o15, o1, o4 = f"{OUT}/15m/{series}.parquet", f"{OUT}/1h/{series}.parquet", f"{OUT}/4h/{series}.parquet"
    if os.path.exists(o15) and os.path.exists(o1) and os.path.exists(o4):
        return series, "skip", 0
    try:
        raw = pd.read_parquet(path)
        if raw.empty:
            return series, "empty", 0
        sym = series.split("~")[0]
        d15 = rth_15m(raw)
        if len(d15) < 50:
            return series, "short", 0
        f15 = features(d15, sym, "15m"); f15.insert(0, "ticker", series)
        f1 = features(to_1h(d15), sym, "1h"); f1.insert(0, "ticker", series)
        f4 = features(to_tf(d15, 240), sym, "4h"); f4.insert(0, "ticker", series)
        f15.to_parquet(o15 + ".tmp", index=False); os.replace(o15 + ".tmp", o15)
        f1.to_parquet(o1 + ".tmp", index=False); os.replace(o1 + ".tmp", o1)
        f4.to_parquet(o4 + ".tmp", index=False); os.replace(o4 + ".tmp", o4)
        return series, "ok", len(f15)
    except Exception as e:
        return series, f"ERR {type(e).__name__}: {str(e)[:100]}", 0


def compute(workers=4):
    for tf in ("15m", "1h", "4h"): os.makedirs(f"{OUT}/{tf}", exist_ok=True)
    files = sorted(glob.glob(f"{SRC}/*.parquet"), key=os.path.getsize, reverse=True)
    t0 = time.time(); st = {}
    with Pool(workers, initializer=_init) as pool:
        for k, (s, r, n) in enumerate(pool.imap_unordered(_one, files, chunksize=2)):
            key = r.split()[0]; st[key] = st.get(key, 0) + 1
            if key == "ERR": print(s, r, flush=True)
            if k % 200 == 0:
                print(f"[{(time.time()-t0)/60:6.1f} min] {k+1}/{len(files)} {st}", flush=True)
    print("compute done", st, flush=True)


def load():
    import duckdb
    for tf in ("1h", "15m", "4h"):
        tgt = f"{OUT}/hist_{tf}.duckdb"
        if os.path.exists(tgt): os.remove(tgt)
        c = duckdb.connect(tgt)
        c.execute(f"CREATE TABLE bars AS SELECT *, 'hist' AS universe FROM read_parquet('{OUT}/{tf}/*.parquet', union_by_name=true)")
        print(tf, c.execute("SELECT count(*), count(DISTINCT ticker), min(date), max(date) FROM bars").fetchone(), flush=True)
        c.close()


if __name__ == "__main__":
    a = sys.argv[1:] or ["all"]
    w = int(a[a.index("--workers") + 1]) if "--workers" in a else 4
    if a[0] in ("compute", "all"): compute(w)
    if a[0] in ("load", "all"): load()
