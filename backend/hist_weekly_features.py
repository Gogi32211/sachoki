"""1W history for the 20-year research (2026-10-28, user: "chvens atlass davumatot 1W taimfreimic" — the TZ7 atlas on weekly bars).

Weekly OHLCV is aggregated from the stitched daily series (hist 1D 2003-09 .. 2021-12-31 + production 1D 2022-01-01 ..) with the convention of data/studio_1w.duckdb:
one bar per Mon-Fri week, `date` = the Sunday BEFORE the week; open = first session's open, close = last session's close,
high / low = extremes, volume = sum. Per series the PRODUCTION feature paths (as hist_intraday_features.py for 1H / 4H):
  t_sig / z_sig / l_sig / vol_bucket / rsi_14 / cci_20 ← hist_intraday_features.features(df, sym, "1w")  (main.compute_all_signals)
  bar_line5                                          ← analyzers.tz_wlnbb.signal_extraction.compute_line5
  full_suffix / bar_body_wick / bar_gap_range        ← studio.enricher _compute_suffixes / _compute_atr14 / _compute_body_wick /
                                                       _compute_gap_range (as research_out/tz7_codes_1h_v1/build.py)
Output: /Volumes/QUANT_RESEARCH/source_data/hist_1d/weekly/ohlcv_1w.parquet, weekly/series/<series>.parquet, then `load` →
weekly/stitched_1w.duckdb (table bars: ticker = series id, date DATE, features). Resumable.
usage: .venv/bin/python hist_weekly_features.py [ohlcv|compute|load|all] [--workers 4] [--tickers A,B]
"""
from __future__ import annotations

import os, sys, time
from multiprocessing import Pool

import numpy as np
import pandas as pd

HD = "/Volumes/QUANT_RESEARCH/source_data/hist_1d"
SRC = f"{HD}/studio_analytics_hist.duckdb"; PROD = "/Users/sachoki/Desktop/sachoki-desktop/data/studio_analytics.duckdb"
OUT = os.environ.get("WEEKLY_OUT", f"{HD}/weekly"); SER = f"{OUT}/series"; OHLCV = f"{OUT}/ohlcv_1w.parquet"


def ohlcv(tickers=None):
    """weekly bars from the STITCHED daily series (hist 1D <= 2021-12-31 + production 1D >= 2022-01-01, same ticker name — as the
    1D atlas build), so the weekly indicators carry 20 years of warm-up into 2022+ (data/studio_1w.duckdb starts 2021-06 and its
    RSI / line5 / vol_bucket are still warming up at the seam). The running, unfinished week is dropped."""
    import duckdb
    os.makedirs(SER, exist_ok=True)
    c = duckdb.connect(); c.execute("SET memory_limit='2GB'"); c.execute(f"SET temp_directory='{OUT}/duck_tmp'")
    c.execute(f"ATTACH '{SRC}' AS h (READ_ONLY)"); c.execute(f"ATTACH '{PROD}' AS p (READ_ONLY)")
    flt = ("AND ticker IN (" + ",".join("'" + t + "'" for t in tickers) + ")") if tickers else ""
    last = c.execute("SELECT max(date) FROM p.bars").fetchone()[0]
    wk_run = pd.Timestamp(last) - pd.Timedelta(days=pd.Timestamp(last).weekday() + 1)         # stamp (Sunday before) of the week of `last`
    wk_last = wk_run if pd.Timestamp(last).weekday() >= 4 else wk_run - pd.Timedelta(days=7)  # keep it only when that week reached Friday
    c.execute(f"""COPY (
        WITH d AS (SELECT * FROM (SELECT DISTINCT ON (ticker, date) ticker, date::DATE date, open, high, low, close, volume FROM h.bars
                                  WHERE date <= '2021-12-31' AND close > 0 AND universe <> 'index' {flt} ORDER BY ticker, date)
                   UNION ALL
                   SELECT * FROM (SELECT DISTINCT ON (ticker, date) ticker, date::DATE date, open, high, low, close, volume FROM p.bars
                                  WHERE date >= '2022-01-01' AND close > 0 AND universe <> 'index' {flt} ORDER BY ticker, date))
        SELECT ticker, (date_trunc('week', date) - INTERVAL 1 DAY)::DATE AS date, arg_min(open, date) AS "open", max(high) AS "high", min(low) AS "low",
               arg_max("close", date) AS "close", sum(volume)::DOUBLE AS "volume", count(*)::INT AS n_days
        FROM d GROUP BY 1, 2 HAVING (date_trunc('week', min(d.date)) - INTERVAL 1 DAY)::DATE <= '{wk_last.date()}'::DATE ORDER BY 1, 2)
        TO '{OHLCV}' (FORMAT parquet, COMPRESSION zstd)""")
    print("weekly ohlcv (last daily", last, "last week kept", wk_last.date(), ")",
          c.execute(f"SELECT count(*), count(DISTINCT ticker), min(date), max(date) FROM '{OHLCV}'").fetchone(), flush=True)


_W: dict = {}


def _init():
    import logging, warnings
    logging.disable(logging.WARNING); warnings.filterwarnings("ignore")
    import main  # noqa: F401
    _W["df"] = pd.read_parquet(OHLCV)
    _W["ix"] = {t: g.index.to_numpy() for t, g in _W["df"].groupby("ticker", sort=False)}


def _one(series):
    out = f"{SER}/{series}.parquet"
    if os.path.exists(out):
        return series, "skip", 0
    try:
        from hist_intraday_features import features
        from analyzers.tz_wlnbb.signal_extraction import compute_line5
        from studio.enricher import _compute_suffixes, _compute_atr14, _compute_body_wick, _compute_gap_range
        g = _W["df"].loc[_W["ix"][series]].sort_values("date")
        if len(g) < 30:
            return series, "short", 0
        o = g[["open", "high", "low", "close", "volume"]].copy()
        o.index = pd.DatetimeIndex(pd.to_datetime(g.date.to_numpy())).tz_localize("UTC")
        f = features(o, series.split("~")[0], "1w")
        l5 = o.copy(); compute_line5(l5); f["bar_line5"] = l5["bar_line5"].astype(str).to_numpy()
        s = f[["open", "high", "low", "close"]].copy()
        s = _compute_suffixes(s); s = _compute_atr14(s); s = _compute_body_wick(s); s = _compute_gap_range(s)
        for col in ("full_suffix", "bar_body_wick", "bar_gap_range"): f[col] = s[col].to_numpy()
        f["date"] = pd.to_datetime(f["date"]).dt.date; f["n_days"] = g.n_days.to_numpy()
        f.insert(0, "ticker", series)
        f.to_parquet(out + ".tmp", index=False); os.replace(out + ".tmp", out)
        return series, "ok", len(f)
    except Exception as e:
        return series, f"ERR {type(e).__name__}: {str(e)[:100]}", 0


def compute(workers=4, tickers=None):
    os.makedirs(SER, exist_ok=True)
    allt = pd.read_parquet(OHLCV, columns=["ticker"]).ticker.value_counts()
    todo = [t for t in allt.index if not tickers or t in tickers]
    t0 = time.time(); st = {}
    with Pool(workers, initializer=_init) as pool:
        for k, (s, r, n) in enumerate(pool.imap_unordered(_one, todo, chunksize=4)):
            key = r.split()[0]; st[key] = st.get(key, 0) + 1
            if key == "ERR": print(s, r, flush=True)
            if k % 500 == 0 or k + 1 == len(todo):
                print(f"[{(time.time()-t0)/60:6.1f} min] {k+1}/{len(todo)} {st}", flush=True)
    print("compute done", st, flush=True)


def load():
    import duckdb
    tgt = f"{OUT}/stitched_1w.duckdb"
    if os.path.exists(tgt): os.remove(tgt)
    c = duckdb.connect(tgt)
    c.execute(f"CREATE TABLE bars AS SELECT *, 'hist' AS universe FROM read_parquet('{SER}/*.parquet', union_by_name=true)")
    print("1w", c.execute("SELECT count(*), count(DISTINCT ticker), min(date), max(date) FROM bars").fetchone(), flush=True)
    c.close()


if __name__ == "__main__":
    a = sys.argv[1:] or ["all"]
    w = int(a[a.index("--workers") + 1]) if "--workers" in a else 4
    tk = set(a[a.index("--tickers") + 1].split(",")) if "--tickers" in a else None
    if a[0] in ("ohlcv", "all"): ohlcv(tk)
    if a[0] in ("compute", "all"): compute(w, tk)
    if a[0] in ("load", "all"): load()
