"""BOX7 / BOX↑ / BOX↓ (user 2026-12-27, RGTI Jul-Sep 2025 "ai 7-8 kvira daaxloebit ert viwro zolshi rom meryeobs fasi", AMD Feb-Apr 2026): a narrow
weekly zone. 1W only, finished weeks only. Rules, all known at the close of the week that carries the mark:

  BOX7   seven weekly closes span <= 0.95 ATR and the seven bars, wicks included, <= 1.7 ATR (ATR14 of the week before the zone)
  frame  their highest high and lowest low; a later week that closes inside may widen it with its wicks, never beyond 1.7 ATR
  BOX↑ / BOX↓  the first weekly close above / below the frame. The next zone counts its seven weeks from that week on.
Not the 📦 BOX row (backend/box_range.py: a 40-bar high base, 15-35 % wide) and not the long bases of ai_journal/bases.py (15+ weeks on 1W).

2026-12-28 (user): own BOX7 row under F·P on 1W and 1D (on 1D at the last session of the week), CSV columns, Ultra filters (attach_latest).
2026-12-28 (user "BOX7-is magvari 1D taimfreimzec"): DBOX7, the same rule on seven DAILY bars, 1D only: b["dbox7"], own row, frame, CSV, Ultra filters.
2026-12-31 (user "daamate BOX7-is dgiuri gasvlis isari orive mxares"): b["box7_out"], 1D: the first DAILY close out of the weekly zone (attach_exits);
  the same day CSV columns and Ultra filters: rows carry box7_out = ["B↑ 0", "B↓ 3"], sessions ago, newest first.
  DBOX7 measured 2004-26 ($8+, $10M+ a day): 254,189 zones, 6.3 per stock and year, 4.6 % wide, broken after 3 days (median), 53 % upwards. Ten days after the
  next open: DBOX↑ +0.11 %, DBOX↓ +0.38 %, any day +0.20 %; against any stock of the same day -0.03 / +0.03; +10 % within ten days 13 % (any day 16 %).
DISPLAY ONLY (b["setup_marks"], b["box7"], b["dbox7"], never b["edges"]): Edge filters, the Brain and scores do not see it.
Measured 2004-26 on all stocks ($8+, $10M+ a day): 51,154 zones, 1.3 per stock and year, half of them broken within 3 weeks, 55 % upwards (32 % when the
close stands at the bottom of the frame, 75 % at the top). Eight weeks after the next open: BOX↑ +0.18 %, BOX↓ +0.84 %, any week +0.90 %; BOX↑ minus any
stock of the same week -0.17, better in 13 of 23 years. RGTI (+77 %) and AMD (+90 %) are the tail: 5 % of BOX↑ rise 30 % within eight weeks. A watch list, not an entry."""
from __future__ import annotations

import functools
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
KEEP_DAYS = 10                                                                # and up to N = 10 sessions for B↑ / B↓
KEEP_WEEKS = 10                                                               # the Ultra filters look back up to N = 10 finished weeks
LATEST: dict = {}
DAY_BARS = 900                                                                # DBOX7 in the nightly file: as many daily bars as the 1D chart loads
FILE_LATEST = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "week_box_latest.json")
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


@functools.lru_cache(maxsize=20000)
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
    """1W: marks on setup_marks and b["box7"] = [low, high, weeks, 0 inside / 1 / -1 broken, first week]; df = ALL loaded weekly bars"""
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
            b["box7"] = [round(L, 4), round(H, 4), k - z["s"] + (0 if out else 1), z["d"] if out else 0, d[z["s"]]]
            name = SEEN if k == z["i"] else (UP if z["d"] > 0 else DN) if out else None
            if name:
                b["setup_marks"] = (b.get("setup_marks") or []) + [name]
                b["setup_marks_info"] = {**(b.get("setup_marks_info") or {}), name: text(z, k, name)}


def attach_daily(result: list, df: pd.DataFrame) -> None:
    """1D: the same b["box7"] on the last session of each week; df = weekly bars, the ones the 1W chart loads, so both charts show the same zones"""
    if not result or df is None or not len(df):
        return
    first = str(result[0].get("date"))[:10]
    weeks = [{"date": str(x)[:10]} for x in df.index if str(x)[:10] >= str(pd.Timestamp(first) - pd.Timedelta(days=7))[:10]]
    attach_bars(weeks, df)
    at = {str(b.get("date"))[:10]: b for b in result}
    for w in weeks:
        b = at.get(last_session(w["date"])) if "box7" in w else None
        if b is not None:
            z = pd.Timestamp(w["box7"][4])
            b["box7"] = w["box7"][:4] + [str(z + pd.Timedelta(days=1) if z.dayofweek == 6 else z)[:10]]      # the Monday of the first week


def attach_exits(result: list, df: pd.DataFrame, wdf: pd.DataFrame) -> None:
    """1D: b["box7_out"] = [1 above / -1 below, low, high]: a daily close out of the BOX7 zone while the close before was not, against the frame known
    at the last finished week. BOX↑ / BOX↓ wait for the weekly close, this one does not; a zone can give several (the price came back in).
    df = daily bars, wdf = the weekly bars of the 1W chart. 2004-26, $10M+ a day: 41,137 up / 30,645 down, 41 % / 34 % go one zone height further
    before a close behind the zone's middle; 20 days later -0.4 / -0.3 % against comparable stocks. A place, not an entry."""
    if not result or df is None or not len(df) or wdf is None or not len(wdf):
        return
    if not finished(wdf.index[-1]):
        wdf = wdf.iloc[:-1]
    if not day_over(df.index[-1]):                                            # a running day can still close anywhere
        df = df.iloc[:-1]
    if not len(wdf) or len(df) < 2:
        return
    d, at = [str(x)[:10] for x in df.index], {str(b.get("date"))[:10]: b for b in result}
    for t, side, L, H in exits(d, df["close"].to_numpy(float), wdf.index, wdf["high"], wdf["low"], wdf["close"]):
        if d[t] in at:
            at[d[t]]["box7_out"] = [side, round(L, 4), round(H, 4)]


def exits(d, c, weeks, wh, wl, wc, first: int = 1) -> list:
    """[(index of the day, 1 / -1, low, high)] in the order of the days, from index `first` on; d = dates "YYYY-MM-DD" and c = closes of finished days,
    weeks / wh / wl / wc = finished weeks"""
    out, d = [], np.asarray(d)
    for z in zones(wh, wl, wc):
        for k in range(z["i"], len(weeks) if z["j"] is None else z["j"]):
            nxt = last_session(str(pd.Timestamp(str(weeks[k])[:10]) + pd.Timedelta(days=7))[:10])
            if nxt < d[first]:
                continue
            L, H = z["edges"][min(k - z["i"], len(z["edges"]) - 1)]
            a, e = np.searchsorted(d, [last_session(str(weeks[k])[:10]), nxt], side="right")
            for t in range(max(a, first), e):                                 # the sessions of the week after the one that set the frame
                side = 1 if c[t] > H >= c[t - 1] else -1 if c[t] < L <= c[t - 1] else 0
                if side:
                    out.append((int(t), side, float(L), float(H)))
    return out


def day_over(day, now=None) -> bool:
    """has the session of `day` closed?"""
    now = now or pd.Timestamp.now(tz="UTC")
    last_session(day)                                                         # loads the calendar
    cal = _CACHE["cal"]
    return not cal.is_session(str(day)[:10]) or now >= cal.session_close(str(day)[:10])


def attach_day_box(result: list, df: pd.DataFrame) -> None:
    """1D: b["dbox7"] = [low, high, days, 0 inside / 1 / -1 broken, first day], the BOX7 rule on daily bars; df = ALL loaded daily bars"""
    if not result or df is None or not len(df):
        return
    if not day_over(df.index[-1]):                                            # a running day can still close anywhere
        df = df.iloc[:-1]
    d = [str(x)[:10] for x in df.index]
    at = {str(b.get("date"))[:10]: b for b in result}
    for z in zones(df["high"], df["low"], df["close"]):
        for k in range(z["i"], (len(d) - 1 if z["j"] is None else z["j"]) + 1):
            b = at.get(d[k])
            if b is not None:
                L, H = z["edges"][min(k - z["i"], len(z["edges"]) - 1)]
                out = k == z["j"]
                b["dbox7"] = [round(L, 4), round(H, 4), k - z["s"] + (0 if out else 1), z["d"] if out else 0, d[z["s"]]]


def _weekly(min_price: float):
    """(newest session, is its week complete, weekly bars of every stock that traded that day), from the 1D database"""
    from ai_journal.db import get_analytics_conn
    with get_analytics_conn() as con:
        last = con.execute("SELECT date FROM bars WHERE universe <> 'index' GROUP BY date HAVING count(*) >= 200 ORDER BY date DESC LIMIT 1").fetchone()[0]
        df = con.execute("""WITH d AS (SELECT ticker, date, open, high, low, close, volume FROM bars WHERE universe <> 'index'
                 AND ticker IN (SELECT DISTINCT ticker FROM bars WHERE universe <> 'index' AND date = ? AND close >= ?)
                 QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1)
               SELECT ticker, date_trunc('week', date)::DATE w, max(date) ld, arg_min(open, date) o, max(high) h, min(low) l, arg_max(close, date) c,
                      sum(close * volume) dv, count(*) n FROM d GROUP BY 1, 2 ORDER BY 1, 2""", [last, min_price]).df()
    day = str(last)[:10]
    return day, day >= last_session(day), df


def _daily(day: str) -> pd.DataFrame:
    """the last DAY_BARS daily bars of every stock that traded on `day`"""
    from ai_journal.db import get_analytics_conn
    with get_analytics_conn() as con:
        return con.execute("""
            WITH u AS (SELECT ticker, min(universe) u FROM bars WHERE universe <> 'index' AND date = CAST(? AS DATE) AND close > 0 GROUP BY 1)
            SELECT b.ticker, b.date, b.high AS h, b.low AS l, b.close AS c FROM bars b JOIN u ON u.ticker = b.ticker AND u.u = b.universe
            WHERE b.close > 0 AND b.date >= CAST(? AS DATE) - INTERVAL 1400 DAY
            QUALIFY row_number() OVER (PARTITION BY b.ticker ORDER BY b.date DESC) <= ? ORDER BY b.ticker, b.date""", [day, day, DAY_BARS]).df()


def build_latest() -> dict:
    """data/week_box_latest.json for the Ultra filters: every live stock, no price or volume limit. rows[ticker] = [low, high, weeks, side, ago, last close]:
    side 0 = the zone still holds, 1 / -1 = closed above / below it `ago` finished weeks before the newest finished one; days = the same for DBOX7;
    out[ticker] = [[1 / -1, sessions ago], ...] = B↑ / B↓ of the last KEEP_DAYS sessions, newest first"""
    t0 = time.time()
    day, done, df = _weekly(0)
    rows, scanned = _newest(df, done)
    dd = _daily(day)
    days, _ = _newest(dd, True)
    res = {"date": day, "done": bool(done), "scanned": scanned, "rows": rows, "days": days, "out": _newest_exits(df, dd, done), "secs": round(time.time() - t0, 1)}
    with open(FILE_LATEST + ".tmp", "w") as f:
        json.dump(res, f)
    os.replace(FILE_LATEST + ".tmp", FILE_LATEST)
    return res


def _newest(df: pd.DataFrame, done: bool):
    """({ticker: its newest zone, if it holds or broke within KEEP_WEEKS bars}, stocks scanned)"""
    rows = {}
    tick = df.ticker.to_numpy()
    cut = np.flatnonzero(np.r_[True, tick[1:] != tick[:-1], True])
    H, L, C = (df[k].to_numpy(float) for k in "hlc")
    for a, b in zip(cut[:-1], cut[1:]):
        m = b if done else b - 1
        got = zones(H[a:m], L[a:m], C[a:m])
        if not got:
            continue
        z, n = got[-1], m - a
        ago = 0 if z["j"] is None else n - 1 - z["j"]
        if ago < KEEP_WEEKS:
            lo, hi = z["edges"][-1]
            rows[tick[a]] = [round(float(lo), 4), round(float(hi), 4), int((n if z["j"] is None else z["j"]) - z["s"]), z["d"], int(ago), round(float(C[b - 1]), 4)]
    return rows, len(cut) - 1


def _cuts(df: pd.DataFrame) -> dict:
    tick = df.ticker.to_numpy()
    cut = np.flatnonzero(np.r_[True, tick[1:] != tick[:-1], True])
    return {tick[a]: (int(a), int(b)) for a, b in zip(cut[:-1], cut[1:])}


def _newest_exits(wdf: pd.DataFrame, ddf: pd.DataFrame, done: bool) -> dict:
    out, wk, dy = {}, _cuts(wdf), _cuts(ddf)
    W, H, L, C = wdf.w.astype(str).to_numpy(), *(wdf[k].to_numpy(float) for k in "hlc")
    D, X = ddf.date.astype(str).str[:10].to_numpy(), ddf.c.to_numpy(float)
    for t, (a, b) in wk.items():
        m, (p, q) = b if done else b - 1, dy.get(t, (0, 0))
        n = q - p
        if m > a and n > 1:
            got = exits(D[p:q], X[p:q], W[a:m], H[a:m], L[a:m], C[a:m], max(1, n - KEEP_DAYS))
            if got:
                out[t] = [[side, n - 1 - i] for i, side, _, _ in reversed(got)]
    return out


def attach_latest(results: list) -> list:
    """Ultra rows: box7 = "IN" (+ "▲" / "▼" when the price stands outside while the week is still running) or "BOX↑ 2" / "BOX↓ 0" (finished weeks ago), and
    box7_low / box7_high / box7_weeks; dbox7, dbox7_low / _high / _days = the same for the daily zone ("DBOX↑ 2" = two sessions ago);
    box7_out = ["B↑ 0", ...], the daily closes out of the weekly zone. Only rows of the file's own date or of the next session: an old zone is not today's."""
    from step_row import _next_session
    try:
        m = os.path.getmtime(FILE_LATEST)
        if LATEST.get("m") != m:
            with open(FILE_LATEST) as f:
                LATEST.update(json.load(f), m=m)
    except (OSError, ValueError):
        return results
    day = LATEST["date"]
    try:
        after = _next_session(day)
    except Exception:                                                         # beyond the calendar: only the exact date counts
        after = None
    for r in results:
        t = (r.get("ticker") or "").upper()
        sd = str(r.get("scan_date") or r.get("vol15_date") or "")[:10] or day
        if sd not in (day, after):
            continue
        for key, name, unit, x in (("box7", "BOX", "weeks", LATEST["rows"].get(t)), ("dbox7", "DBOX", "days", LATEST.get("days", {}).get(t))):
            if not x:
                continue
            lo, hi, bars, side, ago, close = x
            if side:
                mark = f"{name}{'↑' if side > 0 else '↓'} {ago}"
            else:
                p = r.get("last_price") or r.get("close") or close
                mark = "IN" + ("▲" if p > hi else "▼" if p < lo else "")
            r.update({key: mark, f"{key}_low": lo, f"{key}_high": hi, f"{key}_{unit}": bars})
        if LATEST.get("out", {}).get(t):
            r["box7_out"] = [f"B{'↑' if side > 0 else '↓'} {ago}" for side, ago in LATEST["out"][t]]
    return results


def _build() -> dict:
    from focus_setup import MIN_DV, MIN_PRICE
    t0, rows = time.time(), []
    day, done, df = _weekly(MIN_PRICE)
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
    x = build_latest()
    print(f"BOX7 / DBOX7 for the Ultra filters {x['date']}: {len(x['rows'])} / {len(x['days'])} of {x['scanned']} stocks, B↑ / B↓ {len(x['out'])}, {x['secs']} s")
