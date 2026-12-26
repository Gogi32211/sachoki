"""bar_signals_cache.py — the Superchart's /api/bar_signals answer kept until one of its inputs changes (2026-12-10,
user "ki, 3 da 4 gaakete").

A ticker the user already opened today comes back from memory instead of being recomputed (~3.8-4 s → tens of ms).
The answer is cached as the exact JSON bytes FastAPI produced (JSONResponse(jsonable_encoder(result)).body), zlib-compressed,
in a small LRU (MAX_ENTRIES tickers × ~0.4 MB). It is served only while ALL of these are unchanged:
  • today's date;
  • the files the computation reads: every file directly in data/ (the 1D / 4h / 1h / 15m DuckDB files — the nightly swap
    changes them — and every parquet / json store) plus data/hist/ and the zone_pcross store, by name + mtime + size.
    Files that change during the day and are not inputs are skipped (ticker_info_cache.json, brain_*.json, *.log / *.tmp);
  • the OHLCV that api_bar_signals fetches from Massive (data.fetch_ohlcv, same arguments, its own 5-minute cache): a
    fingerprint of its length, first stamp and last 3 rows — so today's forming bar during US hours re-computes.
Anything that cannot be fingerprinted is simply not cached. Internal callers of main.api_bar_signals are untouched; only
the HTTP route goes through here.
"""
from __future__ import annotations

import collections
import datetime as _dt
import hashlib
import os
import re
import threading
import zlib

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(os.path.dirname(HERE), "data")
DIRS = [DATA, os.path.join(DATA, "hist"), os.path.join(DATA, "fill", "app"), "/Volumes/QUANT_RESEARCH/source_data/research_features/zone_pcross"]
VOLATILE = re.compile(r"^(ticker_info_cache\.json|brain_.*\.json|.*\.(log|tmp|lock|wal)|\..*)$")
MAX_ENTRIES = 40

_LOCK = threading.Lock()
_LRU: "collections.OrderedDict" = collections.OrderedDict()
STATS = {"hit": 0, "miss": 0, "uncacheable": 0}


def _files_version() -> str:
    h = hashlib.sha1()
    for d in DIRS:
        try:
            with os.scandir(d) as it:
                ents = sorted((e for e in it if e.is_file() and not VOLATILE.match(e.name)), key=lambda e: e.name)
        except (FileNotFoundError, NotADirectoryError):
            continue
        for e in ents:
            st = e.stat()
            h.update(f"{d}/{e.name}:{st.st_mtime_ns}:{st.st_size};".encode())
    return h.hexdigest()


def _ohlcv_fingerprint(ticker: str, tf: str, bars: int, warmup: int) -> str:
    import pandas as pd
    from data import fetch_ohlcv
    df = fetch_ohlcv(ticker, interval=tf, bars=bars + warmup)
    if df is None or len(df) == 0:
        raise ValueError("no bars")
    tail = pd.util.hash_pandas_object(df.tail(3), index=True).to_numpy().tobytes()
    return hashlib.sha1(tail + f"{len(df)}|{df.index[0]}".encode()).hexdigest()


def serve(ticker: str, tf: str, bars: int, universe: str):
    from fastapi.encoders import jsonable_encoder
    from fastapi.responses import JSONResponse, Response
    import main
    key = (ticker.upper(), tf, int(bars), universe)
    try:
        ver = (_dt.date.today().isoformat(), _files_version(),
               _ohlcv_fingerprint(ticker.upper(), tf, int(bars), int(getattr(main, "_BAR_SIGNALS_WARMUP", 0))))
    except Exception:                                             # noqa: BLE001 — not fingerprintable → not cached
        ver = None
    if ver is not None:
        with _LOCK:
            hit = _LRU.get(key)
            if hit is not None and hit[0] == ver:
                _LRU.move_to_end(key)
                STATS["hit"] += 1
                body = hit[1]
            else:
                body = None
        if body is not None:
            return Response(content=zlib.decompress(body), media_type="application/json", headers={"X-Cache": "hit"})
    result = main.api_bar_signals(ticker, tf=tf, bars=bars, universe=universe)
    raw = JSONResponse(content=jsonable_encoder(result)).body
    with _LOCK:
        if ver is None:
            STATS["uncacheable"] += 1
        else:
            STATS["miss"] += 1
            _LRU[key] = (ver, zlib.compress(raw, 1))
            _LRU.move_to_end(key)
            while len(_LRU) > MAX_ENTRIES:
                _LRU.popitem(last=False)
    return Response(content=raw, media_type="application/json", headers={"X-Cache": "miss" if ver else "off"})
