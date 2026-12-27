"""BOX7 / BOX↑ / BOX↓ (user 2026-12-27, RGTI Jul-Sep 2025 "ai 7-8 kvira daaxloebit ert viwro zolshi rom meryeobs fasi", AMD Feb-Apr 2026): a narrow
weekly zone. 1W only, finished weeks only. Rules, all known at the close of the week that carries the mark:

  BOX7   seven weekly closes span <= 0.95 ATR and the seven bars, wicks included, <= 1.7 ATR (ATR14 of the week before the zone)
  frame  their highest high and lowest low; a later week that closes inside may widen it with its wicks, never beyond 1.7 ATR
  BOX↑ / BOX↓  the first weekly close above / below the frame. The next zone counts its seven weeks from that week on.
Not the 📦 BOX row (backend/box_range.py: a 40-bar high base, 15-35 % wide) and not the long bases of ai_journal/bases.py (15+ weeks on 1W).

DISPLAY ONLY (b["setup_marks"], b["box7"], never b["edges"]): Edge filters, the Brain and scores do not see it.
Measured 2004-26 on all stocks ($8+, $10M+ a day): 51,154 zones, 1.3 per stock and year, half of them broken within 3 weeks, 55 % upwards (32 % when the
close stands at the bottom of the frame, 75 % at the top). Eight weeks after the next open: BOX↑ +0.18 %, BOX↓ +0.84 %, any week +0.90 %; BOX↑ minus any
stock of the same week -0.17, better in 13 of 23 years. RGTI (+77 %) and AMD (+90 %) are the tail: 5 % of BOX↑ rise 30 % within eight weeks. A watch list, not an entry."""
from __future__ import annotations

import json
import os
import threading
import time

import numpy as np
import pandas as pd

import setup_marks as sm

WEEKS, CLOSES, HEIGHT, WARM = 7, .95, 1.7, 20
SEEN, UP, DN = "BOX7", "BOX↑", "BOX↓"
LIST_WEEKS = 4                                                                # the list keeps a break for four weeks
_CACHE: dict = {}
_TTL = 600
_LOCK = threading.Lock()
FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "week_box_list.json")    # built in the nightly update


def zones(h, l, c) -> list:
    """[{s: first week, i: week of BOX7, j: week of the break or None, d: 1 / -1 / 0, edges: [(low, high) known at the close of i, i+1 ...]}];
    the last edges of a broken zone are the ones it broke"""
    h, l, c = (np.asarray(x, float) for x in (h, l, c))
    n, out = len(c), []
    if n <= WARM or not (np.isfinite(np.r_[h, l, c]).all() and (l > 0).all()):
        return out
    atr = sm._atr(h, l, c)
    win = lambda x: np.lib.stride_tricks.sliding_window_view(x, WEEKS)
    hi, lo, a = win(h).max(1), win(l).min(1), np.r_[np.nan, atr[:n - WEEKS]]   # index = first week of the window; ATR of the week before it
    good = np.flatnonzero((np.ptp(win(c), axis=1) <= CLOSES * a) & (hi - lo <= HEIGHT * a) & (hi > lo))
    free = WARM - WEEKS + 1
    for s in good:
        if s < free:
            continue
        i, H, L, d, j = int(s) + WEEKS - 1, hi[s], lo[s], 0, None
        edges = [(L, H)]
        for k in range(i + 1, n):
            if c[k] > H or c[k] < L:
                j, d = k, 1 if c[k] > H else -1
                break
            if max(H, h[k]) - L <= HEIGHT * a[s]:
                H = max(H, h[k])
            if H - min(L, l[k]) <= HEIGHT * a[s]:
                L = min(L, l[k])
            edges.append((L, H))
        out.append(dict(s=int(s), i=i, j=j, d=d, edges=edges))
        free = n if j is None else j
    return out


def last_session(day) -> str:
    """the last trading day of the week `day` belongs to (weekly bars are stamped with the Sunday or the Monday)"""
    import exchange_calendars as xc
    if "cal" not in _CACHE:
        _CACHE["cal"] = xc.get_calendar("XNYS")
    t = pd.Timestamp(str(day)[:10])
    mon = t + pd.Timedelta(days=1) if t.dayofweek == 6 else t - pd.Timedelta(days=t.dayofweek)
    return str(_CACHE["cal"].sessions_in_range(mon, mon + pd.Timedelta(days=4))[-1])[:10]


def finished(day, now=None) -> bool:
    """is the week of `day` over? (its last session has closed)"""
    now = now or pd.Timestamp.now(tz="UTC")
    s = last_session(day)
    return now >= _CACHE["cal"].session_close(s)


def week_over(now=None) -> bool:
    """was the newest closed session the last one of its week? (update_all.sh refreshes the 1w database then)"""
    now = now or pd.Timestamp.now(tz="UTC")
    last_session(now.date())                                                  # loads the calendar
    cal = _CACHE["cal"]
    day = str(cal.date_to_session(str(now.date()), direction="previous"))[:10]
    if cal.session_close(day) > now:
        day = str(cal.previous_session(day))[:10]
    return last_session(day) == day


def text(z, k, name) -> str:
    L, H = z["edges"][min(k - z["i"], len(z["edges"]) - 1)]
    w = k - z["s"] + (0 if k == z["j"] else 1)
    return (f"ზონა {L:.2f}–{H:.2f} ({100 * (H / L - 1):.0f} % სიგანე), {w} კვირა"
            + ("" if name == SEEN else f" · კვირა დაიხურა ზონის {'ზემოთ' if name == UP else 'ქვემოთ'}"))


def attach_bars(result: list, df: pd.DataFrame) -> None:
    """marks on setup_marks and b["box7"] = [low, high, weeks, 0 inside / 1 / -1 broken]; df = ALL loaded weekly bars"""
    if not result or not len(df):
        return
    if not finished(df.index[-1]):                                            # a running week can still close anywhere
        df = df.iloc[:-1]
    d = [str(x)[:10] for x in df.index]
    at = {str(b.get("date"))[:10]: b for b in result}
    for z in zones(df["high"], df["low"], df["close"]):
        end = len(d) - 1 if z["j"] is None else z["j"]
        for k in range(z["i"], end + 1):
            b = at.get(d[k])
            if b is None:
                continue
            L, H = z["edges"][min(k - z["i"], len(z["edges"]) - 1)]
            out = k == z["j"]
            b["box7"] = [round(L, 4), round(H, 4), k - z["s"] + (0 if out else 1), z["d"] if out else 0]
            name = SEEN if k == z["i"] else (UP if z["d"] > 0 else DN) if out else None
            if name:
                b["setup_marks"] = (b.get("setup_marks") or []) + [name]
                b["setup_marks_info"] = {**(b.get("setup_marks_info") or {}), name: text(z, k, name)}


def _build() -> dict:
    from ai_journal.db import get_analytics_conn
    from focus_setup import MIN_DV, MIN_PRICE
    t0, rows = time.time(), []
    with get_analytics_conn() as con:
        last = con.execute("SELECT date FROM bars WHERE universe <> 'index' GROUP BY date HAVING count(*) >= 200 ORDER BY date DESC LIMIT 1").fetchone()[0]
        df = con.execute("""WITH d AS (SELECT ticker, date, open, high, low, close, volume FROM bars WHERE universe <> 'index'
                 AND ticker IN (SELECT DISTINCT ticker FROM bars WHERE universe <> 'index' AND date = ? AND close >= ?)
                 QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1)
               SELECT ticker, date_trunc('week', date)::DATE w, max(date) ld, arg_min(open, date) o, max(high) h, min(low) l, arg_max(close, date) c,
                      sum(close * volume) dv, count(*) n FROM d GROUP BY 1, 2 ORDER BY 1, 2""", [last, MIN_PRICE]).df()
    day = str(last)[:10]
    done = day >= last_session(day)                                           # is the newest week complete in the database?
    scanned = 0
    for t, g in df.groupby("ticker", sort=False):
        dv = g.dv.to_numpy()[-5:].sum() / max(g.n.to_numpy()[-5:].sum(), 1)
        if dv < MIN_DV:
            continue
        scanned += 1
        o, h, l, c = (g[k].to_numpy(float) for k in "ohlc")
        w = [str(x)[:10] for x in g.w]
        m = len(c) if done else len(c) - 1
        got = zones(h[:m], l[:m], c[:m])
        if not got:
            continue
        z = got[-1]
        if z["d"] and m - 1 - z["j"] >= LIST_WEEKS:
            continue
        L, H = z["edges"][-1]
        jump = o[z["s"]:][1:] / c[z["s"]:][:-1]
        now = c[-1]
        rows.append(dict(ticker=t, side=z["d"], close=round(now, 4), dollar_vol_m=round(dv / 1e6, 1), start=w[z["s"]], low=round(L, 4), high=round(H, 4),
                         weeks=(m if z["j"] is None else z["j"]) - z["s"], width_pct=round(100 * (H / L - 1), 1), pos=round(100 * (now - L) / (H - L)),
                         broke=None if z["j"] is None else str(g.ld.iloc[z["j"]])[:10], ago=None if z["j"] is None else m - 1 - z["j"],
                         since_pct=None if z["j"] is None else round(100 * (now / c[z["j"]] - 1), 1),
                         running=0 if done or z["d"] else 1 if now > H else -1 if now < L else 0,     # the unfinished week trades outside: not a break yet
                         seam=bool(((jump >= 3) | (jump <= 1 / 3)).any())))
    rows.sort(key=lambda r: r["width_pct"])
    return {"as_of": day, "week_done": bool(done), "count": len(rows), "scanned": scanned, "rows": rows, "secs": round(time.time() - t0, 1)}


def scan() -> dict:
    from focus_setup import _describe, _signature
    with _LOCK:                                                                # two open tabs share one computation
        hit = _CACHE.get("scan")
        if hit and time.time() - hit[0] < _TTL:
            return hit[1]
        sig = [str(x) for x in _signature()] + [os.path.getmtime(__file__)]    # the bars change once a night; report dates move every day
        res = hit[1] if hit and hit[2] == sig else _saved(sig)
        _describe(res["rows"])
        _CACHE["scan"] = (time.time(), res, sig)
        return res


def _saved(sig) -> dict:
    try:
        with open(FILE) as f:
            x = json.load(f)
        if x["sig"] == sig:
            return x["res"]
    except (OSError, ValueError, KeyError):
        pass
    res = json.loads(json.dumps(_build(), default=float))
    try:
        with open(FILE + ".tmp", "w") as f:
            json.dump({"sig": sig, "res": res}, f)
        os.replace(FILE + ".tmp", FILE)
    except OSError:
        pass
    return res


if __name__ == "__main__":
    import sys
    if "--week-over" in sys.argv:
        sys.exit(0 if week_over() else 3)                                   # 3, not 1: a crash of Python itself exits with 1
    r = scan()
    print(f"BOX7 list {r['as_of']}: {r['count']} stocks of {r['scanned']}, computed in {r['secs']} s")
