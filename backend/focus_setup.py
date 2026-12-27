"""
Daily list of the "Focus on one setup" chain (user 2026-12-26 "ki, daamate yoveldgiuri sia appshi da rame nishani chartze"):
every stock whose last bar stands on one of the four steps, with the entry line and the stop.

  1 VOL-IN   first heavy buying bar, within the last 5 bars
  2 RUN      after step 1 the move is complete (last 15 bars) and price still holds EMA20
  3 TIGHT    a narrow quiet pause in the last 5 bars, its line (top of the bodies) not broken and its stop (low) not lost; n = which pause of the move
  Each step needs the ones before it in the same up-move (setup_marks._chain); one / two = the days of steps 1 and 2.
  4 broke    within the last 5 bars a close left the pause: "volume" = on >= 1.3x the pause volume, "line" = weaker; dropped once a close is behind the stop
Extra row, step 5 (2026-12-27, user "Semotrialebis dasawyisi"): VOL-FAIL within the last 5 bars — the volume bar of step 1 lost its level; its side
is where the price goes now. Dropped once a close is back past the close of that volume bar. It stands beside the steps 1-4, not after them.
Side −1 is the bearish mirror. The rules are setup_marks.focus, the same code that marks the Superchart. Watchlist only: the average
trade of this setup loses a little (setup_marks docstring); nothing here feeds the Brain or any score.
"""
from __future__ import annotations

import threading
import time

import numpy as np
import pandas as pd

import setup_marks as sm

SCAN_BARS, FULL_BARS = 300, 2600            # first pass over everything; the hits again on the bars the Superchart loads (2000 + 600)
MIN_PRICE, MIN_DV = 1.0, 1e6                # the page filters further
BROKE, RUN_BARS, VOL_BARS, TURN = 5, 15, 5, 5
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
    if age[flag] <= BROKE and last[flag] > last[tight]:
        x = marks[last[flag]][flag]
        if not behind(c[last[flag]:], x["stop"]).any():
            return out(4, last[flag], x, how="volume" if x["volx"] >= sm.STRONG else "line")
    if age[tight] <= BROKE:
        t, x = last[tight], marks[last[tight]][tight]
        if not behind(c[t + 1:], x["stop"]).any():
            return out(3, t, x, how=None)
    if age[run] <= RUN_BARS and last[run] > last[tight]:                    # its chain is still open: no pause used up, the volume day not given back
        e, a = sm._ema(c, 20)[-1], marks[last[run]][run]["one"]
        if not behind(c[-1], e) and not behind(c[a:], c[a - 1]).any():
            return out(2, last[run], marks[last[run]][run], how=None)
    if age[vol] <= VOL_BARS and not behind(c[last[vol]:], c[last[vol] - 1]).any():
        return out(1, last[vol], {k: x for k, x in marks[last[vol]][vol].items() if k == "volx"}, how=None)
    return None


def _turn(marks, c):
    """the newest VOL-FAIL that still holds, or None"""
    n = len(c)
    for i in sorted((i for i in marks if n - 1 - i <= TURN), reverse=True):
        for s, name in ((-1, "VOL-FAIL↓"), (1, "VOL-FAIL↑")):
            x = marks[i].get(name)
            if x and not (s * c[i:] < s * c[x["big"]]).any():
                return dict(step=5, side=s, bar=int(i), ago=int(n - 1 - i), how=None, hve=False, **x)
    return None


def states(o, h, l, c, v) -> list:
    """the step the last daily bar stands on (the further one wins, on a tie the newer one) and, on its own row, a lost volume level"""
    o, h, l, c, v = (np.asarray(x, float) for x in (o, h, l, c, v))
    if len(c) < 90 or not (np.isfinite(np.r_[o, h, l, c]).all() and (l > 0).all()):
        return []
    marks: dict = {}
    sm.focus(o, h, l, c, np.nan_to_num(v), "1d", lambda i, name, info, lv=None: marks.setdefault(int(i), {}).__setitem__(name, lv or {}))
    got = [x for s in (1, -1) if (x := _side(s, marks, c))]
    best = [min(got, key=lambda x: (-x["step"], x["ago"]))] if got else []
    return best + [x for x in [_turn(marks, c)] if x]


def state(o, h, l, c, v) -> dict | None:
    return next((x for x in states(o, h, l, c, v) if x["step"] < 5), None)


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
            if np.nanmean(c[-20:] * v[-20:]) >= MIN_DV and states(o, h, l, c, v):
                hits.append(t)
        del df
        full = con.execute(sql.format("AND ticker IN (SELECT unnest(?))"), [days[-1], hits]).df() if hits else pd.DataFrame()
    rows = []
    for t, d, o, h, l, c, v in (_groups(full) if hits else ()):
        jump = o[-90:][1:] / c[-90:][:-1]
        for x in states(o, h, l, c, v):
            rows.append(_row(t, d, c, v, x, jump))
    rows.sort(key=lambda r: (-(r["step"] % 5), r.get("n", 0), r["ago"], -r["dollar_vol_m"]))      # the first pause of a move leads; step 5 comes last
    return {"as_of": str(last)[:10], "count": len(rows), "scanned": len(live), "rows": rows, "secs": round(time.time() - t0, 1)}


def _row(t, d, c, v, x, jump) -> dict:
    r = dict(ticker=t, close=round(c[-1], 4), dollar_vol_m=round(np.nanmean(c[-20:] * v[-20:]) / 1e6, 1), date=str(d[x.pop("bar")])[:10],
             seam=bool(((jump >= 3) | (jump <= 1 / 3)).any()), **x)
    if "line" in r:
        r["risk_pct"] = round(100 * abs(1 - r["stop"] / r["line"]), 1)
        r["to_line_pct"] = round(100 * (r["line"] / c[-1] - 1), 1)
        r["line"], r["stop"] = round(r["line"], 4), round(r["stop"], 4)
    for k in ("one", "two", "big"):                                        # the days of steps 1 and 2 of this very chain, and of the volume bar that failed
        if k in r:
            r[k] = str(d[r[k]])[:10]
    if "level" in r:
        r["level"] = round(r["level"], 4)
    for k in ("move", "volx"):
        if k in r:
            r[k] = round(float(r[k]), 1)
    return r


def _signature():
    """what the saved lists were built on: the last day, and how many split repairs the older prices have had (a repair changes only the past)"""
    from ai_journal.db import get_analytics_conn
    with get_analytics_conn() as con:
        return con.execute("""SELECT date, count(*), round(sum(close), 2), sum(volume), (SELECT count(*) FROM split_rebase_log) FROM bars WHERE universe <> 'index'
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
