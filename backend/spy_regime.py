"""SPY regime per session — close > EMA200 (span 200, adjust=False), the COILFLOOR_AGE_V1 / CF_REGIME_FWD_V1 definition
(2026-11-28, user "ki, gaakete 1 da 2"). Date-level, identical for every ticker. Source: SPY closes from the app DB
(bars, any universe) plus the 20-year research DB for <= 2021 when the research SSD is mounted (EMA warm-up).
Display only: the Superchart greys the 🧊CF chip on a down-regime day (Coil-Floor ≈ market there, H2 SUPPORTED +0.78)."""
from __future__ import annotations
import os, time
import pandas as pd

_HIST = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"
_CACHE: dict = {}
_TTL = 3600


def spy_up_flags() -> dict:
    """{YYYY-MM-DD: True (SPY > EMA200) / False}; {} when SPY is unavailable. 1 h cache (no process-lifetime cache)."""
    if "f" in _CACHE and time.time() - _CACHE["ts"] < _TTL:
        return _CACHE["f"]
    import duckdb
    from studio.paths import db_path
    parts = []
    try:
        con = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
        try:
            parts.append(con.execute("select cast(date as varchar)[:10] d, any_value(close) cl from bars where ticker = 'SPY' group by 1").fetchdf())
        finally:
            con.close()
    except Exception:
        pass
    if os.path.exists(_HIST):
        try:
            con = duckdb.connect(_HIST, read_only=True)
            try:
                parts.append(con.execute("select cast(date as varchar)[:10] d, any_value(close) cl from bars where ticker = 'SPY' and date <= '2021-12-31' group by 1").fetchdf())
            finally:
                con.close()
        except Exception:
            pass
    parts = [p for p in parts if len(p)]
    if not parts:
        return {}
    S = pd.concat(parts[::-1]).drop_duplicates("d", keep="last").sort_values("d").set_index("d").cl.astype(float)
    up = S > S.ewm(span=200, adjust=False).mean()
    f = {d: bool(v) for d, v in up.items()}
    _CACHE.update(f=f, ts=time.time())
    return f


_VT: dict = {}


def vt_weights() -> dict:
    """{date: w} — 📏 managed-SPY weight decided on that close (VOLTGT_SPY_V1): min(1, 16 % / std of the last 20 SPY daily
    returns × sqrt(252)), known at the close of the date (held from the next session). Price closes, app DB + 20-year DB. 1 h cache."""
    if "f" in _VT and time.time() - _VT["ts"] < _TTL:
        return _VT["f"]
    import duckdb
    from studio.paths import db_path
    parts = []
    for path, w in ((db_path("studio_analytics.duckdb"), ""), (_HIST, " and date <= '2021-12-31'")):
        if not os.path.exists(path):
            continue
        try:
            con = duckdb.connect(path, read_only=True)
            try:
                parts.append(con.execute(f"select cast(date as varchar)[:10] d, any_value(close) cl from bars where ticker = 'SPY'{w} group by 1").fetchdf())
            finally:
                con.close()
        except Exception:
            pass
    parts = [p for p in parts if len(p)]
    if not parts:
        return {}
    S = pd.concat(parts[::-1]).drop_duplicates("d", keep="last").sort_values("d").set_index("d").cl.astype(float)
    sig = S.pct_change().rolling(20, min_periods=20).std() * (252 ** 0.5)
    wt = (0.16 / sig).clip(upper=1.0).dropna()
    f = {d: round(float(v), 3) for d, v in wt.items()}
    _VT.update(f=f, ts=time.time())
    return f


def attach_bars(result: list) -> None:
    f = spy_up_flags()
    vt = vt_weights()
    for b in result:
        d = str(b.get("date"))[:10]
        v = f.get(d)
        if v is not None:
            b["spy_up"] = v
        w = vt.get(d)
        if w is not None:
            b["vt_w"] = w
