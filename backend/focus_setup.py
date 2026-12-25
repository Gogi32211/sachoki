"""
Daily list of the "Focus on one setup" chain (user 2026-12-26 "ki, daamate yoveldgiuri sia appshi da rame nishani chartze"):
every stock whose last bar stands on one of the four steps, with the entry line and the stop.

  1 VOL-IN   first heavy buying bar, within the last 5 bars
  2 RUN      the big move on volume is complete (last 15 bars) and price still holds EMA20
  3 TIGHT    the tight quiet pause stands on the last bar: line = top of the pause, stop = its low
  4 broke    within the last 5 bars price left the pause: "volume" = FLAG (close through the line on volume),
             "line" = the line was only touched / closed through without the volume; dropped once a close is behind the stop
Side −1 is the bearish mirror. The rules are setup_marks.focus, the same code that marks the Superchart. Watchlist only: the average
trade of this setup is about zero (memory note, zanger file); nothing here feeds the Brain or any score.
"""
from __future__ import annotations

import threading
import time

import numpy as np
import pandas as pd

import setup_marks as sm

SCAN_BARS, FULL_BARS = 300, 2600            # first pass over everything; the hits again on the bars the Superchart loads (2000 + 600)
MIN_PRICE, MIN_DV = 1.0, 1e6                # the page filters further
BROKE, RUN_BARS, VOL_BARS = 5, 15, 5
_NAMES = {1: ("VOL-IN", "RUN↑", "TIGHT", "FLAG"), -1: ("VOL-IN↓", "RUN↓", "TIGHT↓", "FLAG↓")}
_CACHE: dict = {}
_TTL = 600
_LOCK = threading.Lock()


def _side(s, marks, h, l, c):
    """the step this side stands on at the last bar, or None"""
    n = len(c)
    vol, run, tight, flag = _NAMES[s]
    last = {k: max((i for i, x in marks.items() if k in x), default=-999) for k in _NAMES[s]}
    age = {k: n - 1 - i for k, i in last.items()}
    behind = lambda x, stop: (x < stop) if s > 0 else (x > stop)
    hve = any(x.get(vol, {}).get("hve") for i, x in marks.items() if n - 1 - i <= 60)                   # biggest volume of all bars given
    out = lambda step, i, x, **k: dict(step=step, side=s, bar=int(i), ago=int(n - 1 - i), hve=hve, **x, **k)
    if age[flag] <= BROKE:
        x = marks[last[flag]][flag]
        if not behind(c[last[flag]:], x["stop"]).any():
            return out(4, last[flag], x, how="volume")
    if age[tight] == 0:
        i = n - 1
        while tight in marks.get(i - 1, {}):
            i -= 1
        return out(3, i, marks[n - 1][tight], how=None, bars=n - i)
    if age[tight] <= BROKE:
        t, x = last[tight], marks[last[tight]][tight]
        hit = np.flatnonzero((h[t + 1:] > x["line"]) if s > 0 else (l[t + 1:] < x["line"]))
        if len(hit) and not behind(c[t + 1:], x["stop"]).any():
            return out(4, t + 1 + hit[0], x, how="line")
    if age[run] <= RUN_BARS:
        e = sm._ema(c, 20)[-1]
        if (c[-1] >= e) if s > 0 else (c[-1] <= e):
            return out(2, last[run], marks[last[run]][run], how=None)
    if age[vol] <= VOL_BARS:
        return out(1, last[vol], {k: x for k, x in marks[last[vol]][vol].items() if k == "volx"}, how=None)
    return None


def state(h, l, c, v) -> dict | None:
    """where the last daily bar stands in the chain; the further step wins, on a tie the newer one"""
    h, l, c, v = (np.asarray(x, float) for x in (h, l, c, v))
    if len(c) < 90 or not (np.isfinite(np.r_[h, l, c]).all() and (l > 0).all()):
        return None
    marks: dict = {}
    sm.focus(h, l, c, np.nan_to_num(v), "1d", lambda i, name, info, lv=None: marks.setdefault(int(i), {}).__setitem__(name, lv or {}))
    got = [x for s in (1, -1) if (x := _side(s, marks, h, l, c))]
    return min(got, key=lambda x: (-x["step"], x["ago"])) if got else None


def _groups(df):
    for t, g in df.groupby("ticker", sort=False):
        yield t, g.date.to_numpy(), *(g[k].to_numpy(float) for k in ("open", "high", "low", "close", "volume"))


def _build() -> dict:
    from ai_journal.db import get_analytics_conn
    t0 = time.time()
    sql = """SELECT ticker, date, open, high, low, close, volume FROM bars WHERE universe <> 'index' AND date >= ? {}
             QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1 ORDER BY ticker, date"""
    with get_analytics_conn() as con:
        days = [r[0] for r in con.execute(f"""SELECT date FROM bars WHERE universe <> 'index' GROUP BY date HAVING count(*) >= 200
                                              ORDER BY date DESC LIMIT {FULL_BARS}""").fetchall()]
        last = days[0]
        live = [r[0] for r in con.execute("""SELECT DISTINCT ticker FROM bars WHERE universe <> 'index' AND date = ? AND close >= ?""", [last, MIN_PRICE]).fetchall()]
        df = con.execute(sql.format("AND ticker IN (SELECT unnest(?))"), [days[min(SCAN_BARS, len(days)) - 1], live]).df()
        hits = []
        for t, d, o, h, l, c, v in _groups(df):
            if np.nanmean(c[-20:] * v[-20:]) >= MIN_DV and state(h, l, c, v):
                hits.append(t)
        del df
        full = con.execute(sql.format("AND ticker IN (SELECT unnest(?))"), [days[-1], hits]).df() if hits else pd.DataFrame()
    rows = []
    for t, d, o, h, l, c, v in (_groups(full) if hits else ()):
        x = state(h, l, c, v)
        if not x:
            continue
        jump = o[-90:][1:] / c[-90:][:-1]
        r = dict(ticker=t, close=round(c[-1], 4), dollar_vol_m=round(np.nanmean(c[-20:] * v[-20:]) / 1e6, 1), date=str(d[x.pop("bar")])[:10],
                 seam=bool(((jump >= 3) | (jump <= 1 / 3)).any()), **x)
        if "line" in r:
            r["risk_pct"] = round(100 * abs(1 - r["stop"] / r["line"]), 1)
            r["to_line_pct"] = round(100 * (r["line"] / c[-1] - 1), 1)
            r["line"], r["stop"] = round(r["line"], 4), round(r["stop"], 4)
        for k in ("move", "volx"):
            if k in r:
                r[k] = round(float(r[k]), 1)
        rows.append(r)
    rows.sort(key=lambda r: (-r["step"], r["ago"], -r["dollar_vol_m"]))
    return {"as_of": str(last)[:10], "count": len(rows), "scanned": len(live), "rows": rows, "secs": round(time.time() - t0, 1)}


def _describe(rows) -> None:
    """name, sector and the estimated next report (within 14 days)"""
    from datetime import date
    try:
        from ai_journal.db import get_journal_conn
        with get_journal_conn() as j:
            meta = {r[0]: (r[1], r[2]) for r in j.execute("SELECT ticker,name,sector FROM ticker_meta").fetchall()}
    except Exception:
        meta = {}
    try:
        from brain import answers
        feed, _ = answers._feed()
    except Exception:
        answers, feed = None, {}
    for r in rows:
        r["name"], r["sector"] = meta.get(r["ticker"], ("", ""))
        nxt = answers.next_report(feed[r["ticker"]])[0] if feed.get(r["ticker"]) else None
        if nxt and 0 <= (nxt - date.today()).days <= 14:
            r["report"] = nxt.isoformat()


def scan() -> dict:
    with _LOCK:                                                                # two open tabs share one computation
        hit = _CACHE.get("1d")
        if hit and time.time() - hit[0] < _TTL:
            return hit[1]
        res = _build()
        _describe(res["rows"])
        _CACHE["1d"] = (time.time(), res)
        return res
