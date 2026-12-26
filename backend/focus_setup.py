"""
Daily list of the "Focus on one setup" chain (user 2026-12-26 "ki, daamate yoveldgiuri sia appshi da rame nishani chartze"):
every stock whose last bar stands on one of the four steps, with the entry line and the stop.

  1 VOL-IN   first heavy buying bar, within the last 5 bars
  2 RUN      after step 1 the move is complete (last 15 bars) and price still holds EMA20
  3 TIGHT    a narrow quiet pause in the last 5 bars, its line (top of the bodies) not broken and its stop (low) not lost; n = which pause of the move
  Each step needs the ones before it in the same up-move (setup_marks._chain); one / two = the days of steps 1 and 2.
  4 broke    within the last 5 bars a close left the pause: "volume" = FLAG, "line" = without the volume; dropped once a close is behind the stop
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


def _side(s, marks, c):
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
    if age[tight] <= BROKE:
        t, x = last[tight], marks[last[tight]][tight]
        if not behind(c[t + 1:], x["stop"]).any():
            hit = np.flatnonzero((c[t + 1:] > x["line"]) if s > 0 else (c[t + 1:] < x["line"]))
            return out(4, t + 1 + hit[0], x, how="line") if len(hit) else out(3, t, x, how=None)
    if age[run] <= RUN_BARS and last[run] > last[tight]:                    # its chain is still open: no pause used up, the volume day not given back
        e, a = sm._ema(c, 20)[-1], marks[last[run]][run]["one"]
        if not behind(c[-1], e) and not behind(c[a:], c[a - 1]).any():
            return out(2, last[run], marks[last[run]][run], how=None)
    if age[vol] <= VOL_BARS and not behind(c[last[vol]:], c[last[vol] - 1]).any():
        return out(1, last[vol], {k: x for k, x in marks[last[vol]][vol].items() if k == "volx"}, how=None)
    return None


def state(o, h, l, c, v) -> dict | None:
    """where the last daily bar stands in the chain; the further step wins, on a tie the newer one"""
    o, h, l, c, v = (np.asarray(x, float) for x in (o, h, l, c, v))
    if len(c) < 90 or not (np.isfinite(np.r_[o, h, l, c]).all() and (l > 0).all()):
        return None
    marks: dict = {}
    sm.focus(o, h, l, c, np.nan_to_num(v), "1d", lambda i, name, info, lv=None: marks.setdefault(int(i), {}).__setitem__(name, lv or {}))
    got = [x for s in (1, -1) if (x := _side(s, marks, c))]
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
            if np.nanmean(c[-20:] * v[-20:]) >= MIN_DV and state(o, h, l, c, v):
                hits.append(t)
        del df
        full = con.execute(sql.format("AND ticker IN (SELECT unnest(?))"), [days[-1], hits]).df() if hits else pd.DataFrame()
    rows = []
    for t, d, o, h, l, c, v in (_groups(full) if hits else ()):
        x = state(o, h, l, c, v)
        if not x:
            continue
        jump = o[-90:][1:] / c[-90:][:-1]
        r = dict(ticker=t, close=round(c[-1], 4), dollar_vol_m=round(np.nanmean(c[-20:] * v[-20:]) / 1e6, 1), date=str(d[x.pop("bar")])[:10],
                 seam=bool(((jump >= 3) | (jump <= 1 / 3)).any()), **x)
        if "line" in r:
            r["risk_pct"] = round(100 * abs(1 - r["stop"] / r["line"]), 1)
            r["to_line_pct"] = round(100 * (r["line"] / c[-1] - 1), 1)
            r["line"], r["stop"] = round(r["line"], 4), round(r["stop"], 4)
        for k in ("one", "two"):                                               # the days of steps 1 and 2 of this very chain
            if k in r:
                r[k] = str(d[r[k]])[:10]
        for k in ("move", "volx"):
            if k in r:
                r[k] = round(float(r[k]), 1)
        rows.append(r)
    rows.sort(key=lambda r: (-r["step"], r.get("n", 0), r["ago"], -r["dollar_vol_m"]))      # the first pause of a move leads
    return {"as_of": str(last)[:10], "count": len(rows), "scanned": len(live), "rows": rows, "secs": round(time.time() - t0, 1)}


def _signature():
    from ai_journal.db import get_analytics_conn
    with get_analytics_conn() as con:
        return con.execute("""SELECT date, count(*), round(sum(close), 2), sum(volume) FROM bars WHERE universe <> 'index'
                              GROUP BY date HAVING count(*) >= 200 ORDER BY date DESC LIMIT 1""").fetchone()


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
        r.pop("report", None)
        if nxt and 0 <= (nxt - date.today()).days <= 14:
            r["report"] = nxt.isoformat()


def scan() -> dict:
    with _LOCK:                                                                # two open tabs share one computation
        hit = _CACHE.get("1d")
        if hit and time.time() - hit[0] < _TTL:
            return hit[1]
        sig = _signature()
        res = hit[1] if hit and hit[2] == sig else _build()                    # the bars change once a night; report dates move every day
        _describe(res["rows"])
        _CACHE["1d"] = (time.time(), res, sig)
        return res
