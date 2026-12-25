"""POC per daily bar (2026-12-25, user "ki, daamate POC-is zoli Superchartze"): the price where the regular session traded most.

DISPLAY ONLY. NAKED_POC_V1 (2026-12-09) = 0/3 NULL: an old POC is neither a magnet (revisited in 60 sessions 73 %, the plain
mid of the day 73 %) nor a support. No score, Edge filter or Brain rule reads these fields.

Method (as research_out/naked_poc_v1, there 15m only): 50 equal bins over the daily bar's low..high, each intraday bar's volume spread
evenly over its low..high, POC = centre of the fullest bin, so +- one bin = 2 % of the day's range. Bars: 1m from 2022 on; 15m before that
and for the newest sessions the 1m files do not have yet (poc_src = 1 / 15). 15m agrees with 1m on the side of the close on 84 % of days,
so the newest bar can still change once the nightly brings its 1m bars. A day is left empty when under half of the session is covered or the bars do not
fit the daily high / low within 2 % (split seam, bad print); bars on another split basis are rescaled by daily close / last close.
Sources: intraday_1m/B/<sym>/<year> (nightly, one session behind) · hist_1d/intraday/15m (<= 2021) · bars_from_1m/15m · app studio_15m_base.
Fields: poc (price) · poc_side 1 closed above / -1 below / 0 at the POC (within one bin) · poc_dist (close vs POC, %) · poc_src (1 / 15 minutes)
  · poc_pos (0 = the day's low, 100 = its high)."""
import os
from collections import OrderedDict

import numpy as np
import pandas as pd

_SRC = "/Volumes/QUANT_RESEARCH/source_data"
_HIST = f"{_SRC}/hist_1d/intraday/15m"
_M1 = f"{_SRC}/massive/intraday_1m/B"
_NEW = f"{_SRC}/massive/bars_from_1m/15m"
_DB = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "studio_15m_base.duckdb")
NBIN = 50
_COLS = ["day", "m", "high", "low", "close", "volume", "src"]
_CACHE: "OrderedDict[str, tuple]" = OrderedDict()                              # ticker -> (key, bars)


def _utc(d: pd.DataFrame) -> pd.DataFrame:
    ts = pd.DatetimeIndex(d.date).tz_localize("UTC").tz_convert("America/New_York")
    return d.assign(day=ts.strftime("%Y-%m-%d"), m=ts.hour * 60 + ts.minute, src=15)[_COLS]


def _load1(tk: str, first: str) -> pd.DataFrame:
    """1m bars; only days with bars in at least half of the 26 quarter hours (13 on an early close), else the 15m bars are used"""
    out = []
    for y in range(int(first[:4]), pd.Timestamp.now().year + 1):
        p = f"{_M1}/{tk}/{y}.parquet"
        if os.path.exists(p):
            d = pd.read_parquet(p, columns=["t", "h", "l", "c", "v"])
            ts = pd.DatetimeIndex(pd.to_datetime(d.t, unit="ms", utc=True)).tz_convert("America/New_York")
            m = ts.hour * 60 + ts.minute
            k = np.asarray((m >= 570) & (m < 960))
            day = pd.Series(ts[k].normalize().tz_localize(None)).astype("category")
            day = day.cat.rename_categories([str(c)[:10] for c in day.cat.categories]).astype(str)
            out.append(pd.DataFrame(dict(day=day.to_numpy(), m=np.asarray(m)[k], high=d.h.to_numpy()[k], low=d.l.to_numpy()[k],
                                         close=d.c.to_numpy()[k], volume=d.v.to_numpy()[k], src=1)))
    if not out:
        return pd.DataFrame(columns=_COLS)
    x = pd.concat(out, ignore_index=True)
    x = x[x.day >= first]
    q = (x.m - 570) // 15
    full = q.groupby(x.day).nunique()
    return x[x.day.isin(full.index[full >= 13])]


def _load(tk: str, first: str) -> pd.DataFrame:
    """intraday bars of the regular session from `first` on: day (ET), m (minutes after midnight ET), high, low, close, volume, src (1 / 15)"""
    parts, have = [], first
    p = f"{_HIST}/{tk}.parquet"
    if first < "2022" and os.path.exists(p):
        x = _utc(pd.read_parquet(p, columns=["date", "high", "low", "close", "volume"]))
        parts.append(x[(x.day >= first) & (x.day < "2022")])
    p = f"{_NEW}/{tk}.parquet"
    if os.path.exists(p):
        x = pd.read_parquet(p, columns=["day", "b", "high", "low", "close", "volume"])
        x["day"] = x.day.astype(str).str[:10]
        parts.append(x[x.day >= max(first, "2022")].assign(m=lambda f: 570 + 15 * f.b, src=15)[_COLS])
        have = max(have, str(x.day.max()))
    if os.path.exists(_DB):
        import duckdb
        con = duckdb.connect(_DB, read_only=True)
        try:
            x = con.execute("SELECT DISTINCT ON (date) date, high, low, close, volume FROM bars WHERE ticker = ? AND date >= CAST(? AS TIMESTAMP) "
                            "ORDER BY date", [tk, have]).fetchdf()
        finally:
            con.close()
        if len(x):
            x = _utc(x)
            parts.append(x[x.day > have] if len(parts) else x)
    if not parts:
        return pd.DataFrame(columns=_COLS)
    x = pd.concat(parts, ignore_index=True)
    m1 = _load1(tk, max(first, "2022"))
    if len(m1):
        x = pd.concat([x[~x.day.isin(set(m1.day))], m1], ignore_index=True)
    try:
        from session_volume import _close_minutes
        end = x.day.map(_close_minutes()).fillna(960)                          # early closes end at 13:00
    except Exception:
        end = 960
    ok = (x.m >= 570) & (x.m < end) & (x.volume > 0) & (x.low > 0) & (x.high >= x.low) & (x.close > 0)
    return x.assign(n=(end - 570) / x.src)[ok].sort_values(["day", "m"], ignore_index=True)


def _bars(tk: str, first: str) -> pd.DataFrame:
    mt = lambda p: os.path.getmtime(p) if os.path.exists(p) else 0
    key = (mt(f"{_M1}/{tk}/{pd.Timestamp.now().year}.parquet"), mt(f"{_NEW}/{tk}.parquet"), mt(_DB))
    hit = _CACHE.get(tk)
    if hit and hit[0] == key and hit[1] <= first:
        _CACHE.move_to_end(tk)
        return hit[2]
    x = _load(tk, first)
    _CACHE[tk] = (key, first, x)
    while len(_CACHE) > 6:                                                   # ~10 MB per ticker and year
        _CACHE.popitem(last=False)
    return x


def poc_of_day(hi, lo, vol, H, L):
    """centre of the fullest of 50 bins over [L, H]; hi / lo / vol = the day's 15m bars on the same price basis"""
    if not H > L:
        return None
    e = np.linspace(L, H, NBIN + 1)
    flat = hi - lo < 1e-9 * H                                                  # a one-price bar: all its volume in one bin
    below = np.where(flat[:, None], e > lo[:, None], np.clip((e - lo[:, None]) / np.where(flat, 1, hi - lo)[:, None], 0, 1))
    below[:, 0], below[:, -1] = 0, 1
    prof = np.diff(vol @ below)
    k = int(np.argmax(prof))
    return float((e[k] + e[k + 1]) / 2)


def attach_bars(result: list, ticker: str) -> None:
    if not result:
        return
    x = _bars(ticker.upper(), str(result[0]["date"])[:10])
    if not len(x):
        return
    day = x.day.to_numpy()
    cut = np.r_[0, np.flatnonzero(day[1:] != day[:-1]) + 1, len(x)]
    at = {day[a]: (a, b) for a, b in zip(cut[:-1], cut[1:])}
    hi, lo, cl, vo, need, src, mi = (x[k].to_numpy(float) for k in ("high", "low", "close", "volume", "n", "src", "m"))
    for b in result:
        s = at.get(str(b.get("date"))[:10])
        if not s or not (b.get("close") and b.get("high") and b.get("low")):
            continue
        a, e = s
        H, L, C = float(b["high"]), float(b["low"]), float(b["close"])
        if len(np.unique((mi[a:e] - 570) // 15)) < need[a] * src[a] / 30:             # quarter hours traded vs half of the session's
            continue
        for r in (1.0, C / cl[e - 1]):
            h, l = hi[a:e] * r, lo[a:e] * r
            if abs(h.max() / H - 1) <= .02 and abs(l.min() / L - 1) <= .02:
                break
        else:
            continue
        p = poc_of_day(h, l, vo[a:e], H, L)
        if p is None:
            continue
        b["poc"] = round(p, 4 if p < 10 else 2)
        b["poc_side"] = 0 if abs(C - p) <= (H - L) / NBIN else (1 if C > p else -1)
        b["poc_dist"] = round(100 * (C / p - 1), 2)
        b["poc_src"] = int(src[a])
        b["poc_pos"] = round(100 * (p - L) / (H - L))
