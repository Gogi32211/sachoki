"""
ai_journal/structure.py — 🧩 one structure layer (user 2026-12-06, AMD 1D: "zonidan gascvla xshirad triangles an daxrili
trendlainis gatexvas nishnavs — gavaertianot"): the 📦 base box ▭, the △ triangle and a sloped pivot trendline ╲ on one
chart, plus ONE mark on the bar where the last of them broke that says which structures broke together.

A READING layer, not a signal. 20-year record of each piece alone: box break chased = NULL (SHELF_BREAK_V1 0/3, base
breakouts −0.22), trendline cross above = NULL (validate_trendlines, med −0.93), TRIANGLE_V1 0/3. Whether the
combination differs is only counted descriptively (research_out/structure_confluence_desc) — no verdict.

Pieces (every one known at the bar's close — no hindsight in the marks):
  ▭ box     ai_journal.bases.for_ticker — detector run as of every 3rd bar; exit = first close beyond ceiling + ½ATR
            (floor − ½ATR) after the base's last bar.
  △ tri     ai_journal.triangles.for_ticker — break = first close beyond a line; kept only when the last anchor pivot
            was confirmed (k bars) before the break bar.
  ╲ tl      sloped pivot lines in the style of LuxAlgo "Trendlines with Breaks" (length 14, slope = ATR(14) / 14 × 1):
            a pivot high (14 bars each side) is known 14 bars later; from then the line h[p] − slope·(t − p) is tested
            and the first close above it is an up-break; a newer pivot high replaces the line. Pivot lows mirror it
            (l[p] + slope·(t − p), first close below = down-break). Lines are drawn from the pivot bar, as TradingView
            draws them; the break mark sits only on the bar where the close crossed.
  mark      on a bar with a break, every break of the SAME direction in the last W = 3 bars (that bar included) is listed:
            "▭△╲ 3" — so the mark appears when the last piece broke, never earlier.
"""
from __future__ import annotations

import logging
import time

import numpy as np

from .spike_zones import _load

log = logging.getLogger(__name__)

TL_LEN, TL_MULT, WINDOW = 14, 1.0, 3
GLYPH = {"box": "▭", "tri": "△", "tl": "╲"}
_CACHE: dict = {}
_TTL = 1800


def _atr(h, l, c, n):
    pc = np.r_[c[0], c[:-1]]
    tr = np.maximum(h - l, np.maximum(np.abs(h - pc), np.abs(l - pc)))
    out = np.full(len(tr), np.nan)
    if len(tr) < n:
        return out
    out[n - 1] = tr[:n].mean()                               # Pine ta.atr = RMA seeded with the SMA
    for i in range(n, len(tr)):
        out[i] = (out[i - 1] * (n - 1) + tr[i]) / n
    return out


def _pivot(v, L, high: bool):
    """pivot at p: the extreme of [p−L, p+L], strictly beyond the left side (equal highs → the first one)."""
    n = len(v); out = np.zeros(n, bool)
    for p in range(L, n - L):
        w = v[p - L:p + L + 1]
        if high:
            out[p] = v[p] >= w.max() and v[p] > v[p - L:p].max()
        else:
            out[p] = v[p] <= w.min() and v[p] < v[p - L:p].min()
    return out


def tl_lines(d, h, l, c, L=TL_LEN, mult=TL_MULT):
    """LuxAlgo-style sloped pivot lines → (segments, breaks). Segments: lines that broke and the line still active now."""
    n = len(c); atr = _atr(h, l, c, L)
    ph, pl = _pivot(h, L, True), _pivot(l, L, False)
    segs, brk = [], []
    act = {"upper": None, "lower": None}

    def close_line(side, t, broke):
        a = act[side]
        if a is None:
            return
        val = a["v"] + (-1 if side == "upper" else 1) * a["s"] * (t - a["p"])
        if broke or t == n - 1:
            segs.append({"side": side, "broke": broke, "pivot": d[a["p"]], "known": d[a["p"] + L],
                         "points": [{"time": d[a["p"]], "value": round(float(a["v"]), 4)},
                                    {"time": d[t], "value": round(float(val), 4)}]})
        act[side] = None

    for t in range(n):
        for side, piv, src in (("upper", ph, h), ("lower", pl, l)):
            p = t - L
            if p >= L and piv[p] and np.isfinite(atr[t]):
                close_line(side, t, False)                    # replaced by the newer pivot
                act[side] = {"p": p, "v": float(src[p]), "s": float(atr[t]) / L * mult, "t0": t}
                continue
            a = act[side]
            if a is None or t <= a["t0"]:
                continue
            if side == "upper" and c[t] > a["v"] - a["s"] * (t - a["p"]):
                brk.append({"i": t, "date": d[t], "dir": "up", "kind": "tl"}); close_line(side, t, True)
            elif side == "lower" and c[t] < a["v"] + a["s"] * (t - a["p"]):
                brk.append({"i": t, "date": d[t], "dir": "down", "kind": "tl"}); close_line(side, t, True)
    for side in ("upper", "lower"):
        close_line(side, n - 1, False)
    return segs, brk


def _marks(events, n_window=WINDOW):
    """one mark per (bar, direction) that has a break: all same-direction kinds in the last n_window bars."""
    out = []
    for dr in ("up", "down"):
        ev = sorted((e for e in events if e["dir"] == dr), key=lambda e: e["i"])
        for t in sorted({e["i"] for e in ev}):
            win = [e for e in ev if t - n_window <= e["i"] <= t]
            kinds = [k for k in ("box", "tri", "tl") if any(e["kind"] == k for e in win)]
            now = [k for k in kinds if any(e["kind"] == k and e["i"] == t for e in win)]
            out.append({"date": next(e["date"] for e in ev if e["i"] == t), "dir": dr, "kinds": kinds, "new": now,
                        "n": len(kinds), "text": "".join(GLYPH[k] for k in kinds) + (f" {len(kinds)}" if len(kinds) > 1 else ""),
                        "structure": any(k in ("box", "tri") for k in kinds)})
    out.sort(key=lambda m: m["date"])
    return out


def for_ticker(ticker: str, tf: str = "1d", lookback: int = 1000, window: int = WINDOW) -> dict:
    tf = tf if tf in ("1d", "1w") else "1d"
    lookback = int(max(300, min(lookback, 2500)))
    window = int(max(0, min(window, 20)))
    key = (ticker.upper(), tf, lookback, window)
    hit = _CACHE.get(key)
    if hit and time.time() - hit[0] < _TTL:
        return hit[1]
    from .bases import for_ticker as bases_for
    from .triangles import for_ticker as tri_for, TF_CFG as TRI_CFG

    g = _load(tf, None, lookback, ticker.upper()).reset_index(drop=True)
    if len(g) < 3 * TL_LEN:
        return {"ticker": ticker.upper(), "tf": tf, "bars": int(len(g)), "boxes": [], "triangles": [], "tl": [], "marks": []}
    d = [str(x)[:10] for x in g["date"]]
    pos = {x: i for i, x in enumerate(d)}
    h, l, c = (g[k].to_numpy(float) for k in ("high", "low", "close"))
    events = []

    boxes = []
    try:
        for b in bases_for(ticker, tf=tf, lookback=lookback).get("bases", []):
            boxes.append({k: b.get(k) for k in ("start", "end", "floor", "ceil", "status", "break_date", "height_pct", "run_pct")})
            if b.get("status") in ("up", "down") and b.get("break_date") in pos:
                events.append({"i": pos[b["break_date"]], "date": b["break_date"], "dir": b["status"], "kind": "box"})
    except Exception as e:
        log.warning("structure: bases failed for %s: %s", ticker, e)

    tris = []
    k = TRI_CFG.get(tf, TRI_CFG["1d"])["k"]
    try:
        for p in tri_for(ticker, tf=tf, lookback=lookback).get("patterns", []):
            tris.append({kk: p.get(kk) for kk in ("type", "status", "start", "last_touch", "break_date", "lines", "height_pct", "run_pct")})
            bd, lt = p.get("break_date"), p.get("last_touch")
            if p.get("status") in ("up", "down") and bd in pos and lt in pos and pos[bd] - pos[lt] >= k:
                events.append({"i": pos[bd], "date": bd, "dir": p["status"], "kind": "tri"})
    except Exception as e:
        log.warning("structure: triangles failed for %s: %s", ticker, e)

    segs, tl_brk = tl_lines(d, h, l, c)
    events += tl_brk
    out = {"ticker": ticker.upper(), "tf": tf, "bars": int(len(g)), "first_bar": d[0], "last_bar": d[-1],
           "boxes": boxes, "triangles": tris, "tl": segs, "marks": _marks(events, window),
           "events": [{k: e[k] for k in ("date", "dir", "kind")} for e in sorted(events, key=lambda e: e["i"])],
           "params": {"tl_len": TL_LEN, "tl_mult": TL_MULT, "window": window}}
    _CACHE[key] = (time.time(), out)
    return out
