"""E200✓ / E200✗ (user 2026-12-26 "ki, daamate E200✓ EDGE zolshi bearish versiit da yoveldgiuri sia"; from the VAC picture "დამკვიდრდა / ჩამოვარდა"):
which returns above EMA200 settle there. 1D only. Rules, all known at the close of the bar that carries the mark:

  day 0     first close above EMA200 after a close under it (how long it was under does not matter: VAC hugged the line before 4 of its 7 good returns)
  days 1-10 ten closes in a row above it, and each of the three signs on at least one of these days:
            GAP↑ (low > the previous high) · RS (close / SPY above its own EMA200) · PREP (para_engine para_prep)
  day 10    the close is >= 2 ATR above EMA200 -> E200✓ on this bar, never on an earlier one
E200✗ = the bearish version: ten closes in a row under the same EMA200, GAP↓, RS under its EMA200, PREP on reciprocal prices.

DISPLAY ONLY (b["setup_marks"], never b["edges"]): Edge filters, the Brain and scores do not see it.
Measured 2004-26 on all stocks ($8+, $10M+ a day), against the other returns that also closed ten days in a row on their side:
  holds (>= 90 % of the next 60 closes on the side): E200✓ 66 % vs 45 % (n 10,133 / 52,416), E200✗ 57 % vs 40 % (n 9,697 / 47,081); better in 23 of 23 years, both sides.
  buying the next open: 60 days later the same as the unmarked ones of the same month (-0.02 pp); out on the first close under EMA200: mean +3.1 %,
  median -5.3 %, 31 % winners, +1.1 pp over the unmarked of the same month (t 2.3: a few big winners). Shorting E200✗ loses (-5.5 % mean, worse than the unmarked).
So it is a filter for what to watch, not an entry."""
from __future__ import annotations

import json
import os
import threading
import time

import numpy as np
import pandas as pd

import setup_marks as sm

DAYS, FAR, WARM = 10, 2.0, 250
UP, DN = "E200✓", "E200✗"
LIST_DAYS = 10                                                                # the daily list: marks of the last 10 sessions that still hold
_CACHE: dict = {}
_TTL = 600
_LOCK = threading.Lock()
FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "ema200_list.json")      # built in the nightly update, so the page opens at once


def _prep(o, h, l, c, v, d):
    from para_engine import compute_para_series
    r = compute_para_series(pd.DataFrame(dict(open=o, high=h, low=l, close=c, volume=v), index=pd.to_datetime(d)), is_daily=True)
    return r["para_prep"].to_numpy(bool) if r is not None else np.zeros(len(c), bool)


def crossings(o, h, l, c, v, d, spy, far=FAR) -> list:
    """every (bar of the mark, side, numbers) in time order; d = 'YYYY-MM-DD' strings, spy = {date: SPY close}"""
    o, h, l, c, v = (np.asarray(x, float) for x in (o, h, l, c, v))
    n, out = len(c), []
    if n <= WARM + DAYS or not (np.isfinite(np.r_[o, h, l, c]).all() and (l > 0).all()):
        return out
    v = np.nan_to_num(v)
    bench = pd.Series(spy).reindex(d).to_numpy(float)
    e, atr, ratio = sm._ema(c, 200), sm._atr(h, l, c), c / bench
    ok = np.isfinite(ratio)
    em = np.full(n, np.nan)
    em[ok] = pd.Series(ratio[ok]).ewm(span=200, adjust=False, min_periods=120).mean()
    for s in (1, -1):                                                         # both sides read the EMA200 that is drawn on the chart
        up = s * (c - e) > 0
        first = [i for i in np.flatnonzero(up & ~np.r_[True, up[:-1]]) if i >= WARM and i + DAYS < n and up[i:i + DAYS + 1].all()]
        gap = np.r_[False, l[1:] > h[:-1] if s > 0 else h[1:] < l[:-1]]
        with np.errstate(invalid="ignore"):
            rs = s * (ratio - em) > 0
        prep = None
        for i in first:
            j = i + DAYS
            dist = s * (c[j] - e[j]) / atr[j]
            if not dist >= far or not gap[i + 1:j + 1].any() or not rs[i + 1:j + 1].any():
                continue
            if prep is None:
                prep = _prep(o, h, l, c, v, d) if s > 0 else _prep(1 / o, 1 / l, 1 / h, 1 / c, v, d)
            if prep[i + 1:j + 1].any():
                day = lambda x: int(np.argmax(x[i + 1:j + 1])) + 1
                out.append((int(j), s, dict(back=int(i), gap=day(gap), rs=day(rs), prep=day(prep), dist=float(dist))))
    return sorted(out, key=lambda x: x[0])


def text(s, x, d) -> str:
    b = d[x["back"]]
    return (f"{b[8:10]}.{b[5:7]}.{b[:4]} დაბრუნდა EMA200-ის {'ზემოთ' if s > 0 else 'ქვემოთ'} და {DAYS} დღე ზედიზედ იქ დაიხურა · "
            f"GAP{'↑' if s > 0 else '↓'} მე-{x['gap']} დღეს, RS{'' if s > 0 else ' სუსტი'} მე-{x['rs']}, PREP{'' if s > 0 else '↓'} მე-{x['prep']} · "
            f"ახლა EMA200-დან {x['dist']:.1f} ATR")


def attach_bars(result: list, df: pd.DataFrame) -> None:
    """adds the marks to setup_marks; df = ALL loaded bars (the shown ones plus the warm-up), so EMA200 does not depend on the zoom"""
    from spy_regime import spy_close
    d = [str(x)[:10] for x in df.index]
    at = {str(b.get("date"))[:10]: b for b in result}
    for j, s, x in crossings(df["open"], df["high"], df["low"], df["close"], df["volume"], d, spy_close()):
        b = at.get(d[j])
        if b is not None:
            k = UP if s > 0 else DN
            b["setup_marks"] = (b.get("setup_marks") or []) + [k]
            b["setup_marks_info"] = {**(b.get("setup_marks_info") or {}), k: text(s, x, d)}


def _build() -> dict:
    from ai_journal.db import get_analytics_conn
    from focus_setup import FULL_BARS, MIN_DV, MIN_PRICE, _groups
    from spy_regime import spy_close
    t0, spy, rows = time.time(), spy_close(), []
    with get_analytics_conn() as con:
        days = [r[0] for r in con.execute(f"""SELECT date FROM bars WHERE universe <> 'index' GROUP BY date HAVING count(*) >= 200
                                              ORDER BY date DESC LIMIT {FULL_BARS}""").fetchall()]
        live = [r[0] for r in con.execute("SELECT DISTINCT ticker FROM bars WHERE universe <> 'index' AND date = ? AND close >= ?", [days[0], MIN_PRICE]).fetchall()]
        q = """SELECT ticker, date, open, high, low, close, volume FROM bars WHERE universe <> 'index' AND date >= ?
               AND ticker IN (SELECT unnest(?)) QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1 ORDER BY ticker, date"""
        near = []                                                             # pass 1, 700 bars: who can have a mark of the last LIST_DAYS that still holds
        for t, d, o, h, l, c, v in _groups(con.execute(q, [days[min(700, len(days)) - 1], live]).df()):
            if len(c) <= WARM + DAYS or np.nanmean(c[-20:] * v[-20:]) < MIN_DV:
                continue
            with np.errstate(all="ignore"):
                x = c / sm._ema(c, 200) - 1                                   # the seed of a 700-bar EMA200 still weighs 0.1 %: hence the slack
            x = x if x[-1] > 0 else -x
            if x[-DAYS - 1:].min() > -.01 and x[-LIST_DAYS - DAYS - 2:].min() < .01 or len(c) < 700:
                near.append(t)
        for k in range(0, len(near), 500):                                    # pass 2: the rule itself on the full history
            for t, d, o, h, l, c, v in _groups(con.execute(q, [days[-1], near[k:k + 500]]).df()):
                n = len(c)
                e = sm._ema(c, 200)
                side = 1 if c[-1] > e[-1] else -1
                ds = [str(x)[:10] for x in d]
                got = [(j, x) for j, s, x in crossings(o, h, l, c, v, ds, spy) if s == side and n - 1 - j <= LIST_DAYS and (s * (c - e))[j:].min() > 0]
                if not got:
                    continue
                j, x = got[-1]
                jump = o[-90:][1:] / c[-90:][:-1]
                rows.append(dict(ticker=t, side=side, close=round(c[-1], 4), dollar_vol_m=round(np.nanmean(c[-20:] * v[-20:]) / 1e6, 1), date=ds[j], back=ds[x["back"]],
                                 ago=n - 1 - j, gap=x["gap"], rs=x["rs"], prep=x["prep"], dist=round(x["dist"], 1), ema200=round(e[-1], 4),
                                 over_pct=round(100 * (c[-1] / e[-1] - 1), 1), since_pct=round(100 * (c[-1] / c[j] - 1), 1),
                                 seam=bool(((jump >= 3) | (jump <= 1 / 3)).any())))
    rows.sort(key=lambda r: (r["ago"], -r["dist"]))
    return {"as_of": str(days[0])[:10], "count": len(rows), "scanned": len(live), "rows": rows, "secs": round(time.time() - t0, 1)}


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


def scan() -> dict:
    from focus_setup import _describe, _signature
    with _LOCK:                                                                # two open tabs share one computation
        hit = _CACHE.get("1d")
        if hit and time.time() - hit[0] < _TTL:
            return hit[1]
        sig = [str(x) for x in _signature()] + [os.path.getmtime(__file__)]    # the bars change once a night; report dates move every day
        res = hit[1] if hit and hit[2] == sig else _saved(sig)
        _describe(res["rows"])
        _CACHE["1d"] = (time.time(), res, sig)
        return res


if __name__ == "__main__":
    r = scan()
    print(f"E200 list {r['as_of']}: {r['count']} stocks, computed in {r['secs']} s")
