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
any day +0.46 — the price also rose on average after the ↓ marks."""
import numpy as np
import pandas as pd

import setup_marks as sm

N, OVER, UNDER, WIDE, HIGH = 3, .25, .5, 3.0, 1.5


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
    """{bar: [(name, side, text)]}"""
    o, h, l, c = (np.asarray(x, float) for x in (o, h, l, c))
    out = {}
    if len(c) < 61 or not (np.isfinite(np.r_[o, h, l, c]).all() and (l > 0).all()):
        return out

    def add(i, name, s, text, stop):
        out.setdefault(i, []).append((name, s, f"{text}. სტოპი {stop:.2f}, რისკი {100 * abs(1 - stop / c[i]):.1f} %"))
    for s, H, L, C in ((1, h, l, c), (-1, 1 / l, 1 / h, 1 / c)):
        for i, k, low in _zone(H, L, C, sm._atr(H, L, C)):
            add(i, "P1", s, f"{k} ბარი EMA20-სა და EMA50-ს შორის, დახურვა ისევ EMA20-ის {'ზემოთ' if s > 0 else 'ქვემოთ'}", low if s > 0 else 1 / low)
    atr, lag = sm._atr(h, l, c), sm.LOOSE["lag"]
    for s, x in ((1, (o, h, l, c)), (-1, (-o, -l, -h, -c))):
        low = x[2]
        sm._retest(*x, atr, s, lambda i, _, t: add(i, "P2", s, t, s * low[i]), sm.LOOSE)
        sm._fib(*x, atr, s, lambda i, _, t: add(i, "P3", s, t, s * low[i - lag:i + 1].min()), sm.LOOSE)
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
    """b["step_row"] = [[name, side, text]]; df = ALL loaded bars, so P1-P3 do not depend on the zoom"""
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
