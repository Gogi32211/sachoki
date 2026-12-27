"""FOCUS·PB row (2026-12-27, user "es signalebi davamatot sachoki appshi ert xazshi"): the marks of the user's two TradingView scripts in one row.

Focus 1-2-3-4: 1 2 3 4 and ↺ (the volume bar lost its level) of backend/setup_marks.py, exactly the marks drawn on the candles: 3 once per pause,
  "4?" = the line broke on weak volume. Reads b["setup_marks"], so it runs after setup_marks.attach_bars.
Pullback 1-2-3 (normal mode of the script; the strict twins PB-GO, R→S, FIB61 stay on the EDGE row):
  P1  EMA20 > EMA50, EMA50 rising; >= 3 closes in a row between EMA50 − 0.5 ATR and EMA20 + 0.25 ATR, at least one at or under EMA20, the last 3 bars
      <= 3 ATR wide, after a high >= EMA20 + 1.5 ATR; then the first higher close above EMA20. Stop = the low of the zone.
  P2  setup_marks._retest with LOOSE: a broken pivot high held from above with a green hammer. Stop = the low of the bar.
  P3  setup_marks._fib with LOOSE: a bullish engulfing at 47-70 % of a leg >= 5 ATR. Stop = the low of the pullback.
↓ = the bearish mirrors (P1 on 1 / price, P2 and P3 on the negative price). Stamped on the bar whose close completes it, never moves.
Display only, not an edge. A quarter of all stocks 2004-26 ($8+, $10M+, raw, 20 days): P1↑ +0.58 %, P2↑ +0.29, P3↑ +0.12, P1↓ +0.55, P2↓ +0.73, P3↓ +0.26,
any day +0.46 — the price also rose on average after the ↓ marks.

Ultra filters: build() writes the marks of the last DAYS daily bars of every stock to data/step_row_latest.json (nightly, ~25 s), attach_latest() puts them on the rows."""
import json
import os
import time

import numpy as np
import pandas as pd

import setup_marks as sm

N, OVER, UNDER, WIDE, HIGH = 3, .25, .5, 3.0, 1.5
BARS, DAYS = 600, 10                         # Ultra: history read per stock (300 bars already give the same marks), marks kept (the page's N goes to 10)
FILE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "step_row_latest.json")
_CACHE: dict = {}


def _zone(h, l, c, atr):
    """[(bar, bars in the zone, lowest low)] of P1"""
    e2, e5 = sm._ema(c, 20), sm._ema(c, 50)
    roll = lambda x, k, f: getattr(pd.Series(x).rolling(k), f)().to_numpy()
    before = np.r_[np.full(N, np.nan), roll(h, 31 - N, "max")[:-N]]
    ok = (e2 > e5) & (e5 > np.r_[np.full(10, np.nan), e5[:-10]]) & (roll(h, N, "max") - roll(l, N, "min") <= WIDE * atr) & (before >= e2 + HIGH * atr)
    inside = (c >= e5 - UNDER * atr) & (c <= e2 + OVER * atr)
    out, run, low, under, ready = [], 0, np.inf, False, False
    for i in range(1, len(c)):
        go = ready and c[i] > e2[i] and c[i] > c[i - 1]
        if go:
            out.append((i, run, min(low, l[i])))
        if inside[i] and not go:
            run, low, under = run + 1, min(low, l[i]), under or c[i] <= e2[i]
        else:
            run, low, under = 0, np.inf, False
        ready = i >= 80 and run >= N and under and bool(ok[i])
    return out


def pullbacks(o, h, l, c) -> dict:
    """{bar: [(name, side, text, level or None)]}; level = {"at": prices, "back": bars since the level began} of P2 (the level) and P3 (50 and 61.8 %)"""
    o, h, l, c = (np.asarray(x, float) for x in (o, h, l, c))
    out = {}
    if len(c) < 61 or not (np.isfinite(np.r_[o, h, l, c]).all() and (l > 0).all()):
        return out

    def add(i, name, s, text, stop, lv=None):
        lv = lv and dict(at=[round(float(y), 4) for y in lv["at"]], back=int(lv["back"]))
        out.setdefault(i, []).append((name, s, f"{text}. სტოპი {stop:.2f}, რისკი {100 * abs(1 - stop / c[i]):.1f} %", lv))
    for s, H, L, C in ((1, h, l, c), (-1, 1 / l, 1 / h, 1 / c)):
        for i, k, low in _zone(H, L, C, sm._atr(H, L, C)):
            add(i, "P1", s, f"{k} ბარი EMA20-სა და EMA50-ს შორის, დახურვა ისევ EMA20-ის {'ზემოთ' if s > 0 else 'ქვემოთ'}", low if s > 0 else 1 / low)
    atr, lag = sm._atr(h, l, c), sm.LOOSE["lag"]
    for s, x in ((1, (o, h, l, c)), (-1, (-o, -l, -h, -c))):
        low = x[2]
        sm._retest(*x, atr, s, lambda i, _, t, lv: add(i, "P2", s, t, s * low[i], lv), sm.LOOSE)
        sm._fib(*x, atr, s, lambda i, _, t, lv: add(i, "P3", s, t, s * low[i - lag:i + 1].min(), lv), sm.LOOSE)
    return out


def _focus(result: list) -> list:
    """per bar the Focus marks as the chart draws them (SuperchartPanel.jsx, memo `focus`)"""
    out = [[] for _ in result]
    for s, (one, two, three, four, fail) in ((1, ("VOL-IN", "RUN↑", "TIGHT", "FLAG", "VOL-FAIL↑")), (-1, ("VOL-IN↓", "RUN↓", "TIGHT↓", "FLAG↓", "VOL-FAIL↓"))):
        shown = None
        for i, b in enumerate(result):
            info, lv = b.get("setup_marks_info") or {}, b.get("setup_lv") or {}
            has = lambda k: k in (b.get("setup_marks") or [])
            if has(one):
                out[i].append(("1", s, info.get(one, "")))
                shown = None
            if has(two):
                out[i].append(("2", s, info.get(two, "")))
            if fail in lv:
                out[i].append(("↺", s, info.get(fail, "")))
            if has(four):
                out[i].append(("4?" if lv.get(four, {}).get("volx", 9) < sm.STRONG else "4", s, info.get(four, "")))
            elif three in lv:
                if lv[three]["n"] != shown:
                    out[i].append(("3", s, info.get(three, "")))
                shown = lv[three]["n"]
    return out


def attach_bars(result: list, df: pd.DataFrame, tf: str = "1d") -> None:
    """b["step_row"] = [[name, side, text]] (P1-P3 with a 4th item, the level); df = ALL loaded bars, so P1-P3 do not depend on the zoom"""
    k = len(df) - len(result)
    if not result or k < 0 or tf not in sm.TFS:
        return
    c = df["close"].to_numpy(float)
    pb = pullbacks(df["open"], df["high"], df["low"], c)
    for i, (b, row) in enumerate(zip(result, _focus(result))):
        j = k + i
        if b.get("close") is not None and abs(float(b["close"]) - c[j]) <= max(1e-3 * abs(c[j]), .006):      # another bar → no pullback mark
            row = row + pb.get(j, [])
        if row:
            b["step_row"] = [list(x) for x in row]


def latest(o, h, l, c, v) -> list:
    """["P1↑ 0", "3↓ 4", ...]: every mark of the last DAYS bars with its age in bars, the newest one of each kind"""
    o, h, l, c, v = (np.asarray(x, float)[-BARS:] for x in (o, h, l, c, v))
    n = len(c)
    if n < 61 or not (np.isfinite(np.r_[o, h, l, c]).all() and (l > 0).all()):
        return []
    bars = [{"setup_marks": [], "setup_lv": {}} for _ in range(n)]

    def put(i, name, info, lv=None):
        bars[i]["setup_marks"].append(name)
        if lv and ("line" in lv or "level" in lv):                            # the same filter as setup_marks.attach_bars
            bars[i]["setup_lv"][name] = lv
    sm.focus(o, h, l, c, np.nan_to_num(v), "1d", put)
    pb, age = pullbacks(o, h, l, c), {}
    for i, row in enumerate(_focus(bars)):
        if n - 1 - i < DAYS:
            for x in row + pb.get(i, []):
                age[x[0] + ("↑" if x[1] > 0 else "↓")] = n - 1 - i
    return [f"{k} {a}" for k, a in age.items()]


def build() -> dict:
    from ai_journal.db import get_analytics_conn
    from focus_setup import _groups
    t0, rows = time.time(), {}
    with get_analytics_conn() as con:
        days = [r[0] for r in con.execute(f"""SELECT date FROM bars WHERE universe <> 'index' GROUP BY date HAVING count(*) >= 200
                                              ORDER BY date DESC LIMIT {BARS}""").fetchall()]
        live = [r[0] for r in con.execute("SELECT DISTINCT ticker FROM bars WHERE universe <> 'index' AND date = ? ORDER BY 1", [days[0]]).fetchall()]
        for k in range(0, len(live), 1000):
            df = con.execute("""SELECT ticker, date, open, high, low, close, volume FROM bars WHERE universe <> 'index' AND date BETWEEN ? AND ? AND ticker IN (SELECT unnest(?))
                                QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1 ORDER BY ticker, date""", [days[-1], days[0], live[k:k + 1000]]).df()
            for t, _, o, h, l, c, v in _groups(df):
                x = latest(o, h, l, c, v)
                if x:
                    rows[t] = x
    res = {"date": str(days[0])[:10], "scanned": len(live), "rows": rows, "secs": round(time.time() - t0, 1)}
    with open(FILE + ".tmp", "w") as f:
        json.dump(res, f, ensure_ascii=False)
    os.replace(FILE + ".tmp", FILE)
    return res


def _next_session(day: str) -> str:
    import exchange_calendars as xc
    if "cal" not in _CACHE:
        _CACHE["cal"] = xc.get_calendar("XNYS")
    return str(_CACHE["cal"].date_to_session(pd.Timestamp(day) + pd.Timedelta(days=1), direction="next"))[:10]


def attach_latest(results: list) -> list:
    """Ultra rows: `fp` = latest() of the row's own scan date. A preview row of the next session gets the same marks one bar older;
    any other date gets nothing (an old mark is not today's)."""
    try:
        m = os.path.getmtime(FILE)
        if _CACHE.get("m") != m:
            with open(FILE) as f:
                _CACHE.update(json.load(f), m=m)
    except (OSError, ValueError):
        return results
    day = _CACHE["date"]
    try:
        after = _next_session(day)
    except Exception:                                                         # beyond the calendar: only the exact date counts
        after = None
    for r in results:
        x = _CACHE["rows"].get((r.get("ticker") or "").upper())
        sd = str(r.get("scan_date") or r.get("vol15_date") or "")[:10] or day
        late = 0 if sd == day else 1 if sd == after else None
        if x and late is not None:
            r["fp"] = [f"{k} {int(a) + late}" for k, a in (y.split(" ") for y in x)]
    return results


if __name__ == "__main__":
    r = build()
    print(f"F·P marks {r['date']}: {len(r['rows'])} of {r['scanned']} stocks, {r['secs']} s")
