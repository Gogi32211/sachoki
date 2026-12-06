"""
ai_journal/structure.py — 🧩 one structure layer (user 2026-12-06, AMD 1D: "zonidan gascvla xshirad triangles an daxrili
trendlainis gatexvas nishnavs — gavaertianot"): the 📦 base box ▭, the △ triangle and a sloped pivot trendline ╲ on one
chart, plus ONE mark on the bar where the last of them broke that says which structures broke together.

A READING layer, not a signal. 20-year record of each piece alone: box break chased = NULL (SHELF_BREAK_V1 0/3, base
breakouts −0.22), trendline cross above = NULL (validate_trendlines, med −0.93), TRIANGLE_V1 0/3. Whether the
combination differs is only counted descriptively (research_out/structure_confluence_desc) — no verdict.

STRUCT v2 (2026-12-06) — one causal algorithm, line-for-line the same in Pine (analysis/261206_STRUCTURE_confluence.pine,
TradingView "261206 Structure Confluence ▭△╲"); checked on 10 tickers in TradingView: 166 / 176 app marks on the same day,
171 within ±2 bars (the rest = TradingView's dividend-adjusted prices). algo=1 keeps the old tab-based version for comparison.
  ▭ box     box_causal — the Bases-tab detector bases._base_at run at EVERY bar and tracked causally (see its docstring).
  △ tri     tri_causal — the Triangles-tab rules searched causally on pivot bars, ≥ TRI_TOUCH touches (see its docstring).
  ╲ tl      sloped pivot lines in the style of LuxAlgo "Trendlines with Breaks" (length 14, slope = ATR(14) / 14 × 1):
            a pivot high (14 bars each side) is known 14 bars later; from then the line h[p] − slope·(t − p) is tested
            and the first close above it is an up-break; a newer pivot high replaces the line. Pivot lows mirror it.
  mark      on a bar with a break, every break of the SAME direction in the last W bars (that bar included) is listed:
            "▭△╲ 3" — so the mark appears when the last piece broke, never earlier.
WHY v2: the Bases / Triangles tabs choose their historical exits with hindsight (a failed breakout that came back into the
base is merged into it, so only breakouts that kept going are labelled). Audit, 150 liquid tickers 2021-26, raw 20 bars after
the exit: tab ▭ up +8.3 % (81 % win), tab ▭ down −5.0 % (32 %); causal v2 ▭ up +1.6 % (53 %), ▭ down +2.2 % (56 %)
(research_out/structure_confluence_desc/converge.out). The causal exit carries no direction — a reading layer only.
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


# ───────────────────────── STRUCT v2 (2026-12-06): one causal algorithm, identical in Pine (analysis/261206_STRUCTURE_confluence.pine)
BOX_CFG = dict(k=3, min_len=40, max_len=300, step=5, min_h=0.06, max_h=0.45)
TRI_K, TRI_MIN_LEN, TRI_MAX_LEN, TRI_LAST_J = 3, 15, 250, 3
TRI_TOUCH = 8      # △ touches of both lines (Triangles tab 6): 6 → 6.2 marks / ticker-yr, 8 → 3.5 (= the box rate), 9 → 2.2
BOX_COOL = 20      # a same-direction box exit within 20 bars of the last one is not a new mark (exit, back in, out again)


def box_causal(h, l, c, atr, cfg=BOX_CFG):
    """▭ the Bases-tab detector (bases._base_at, unchanged) run at EVERY bar, tracked causally:
    a detection that overlaps the tracked base (≥ 50 % of the shorter box, or floor and ceiling within 1.5 ATR) continues it
    and the longest box seen is its exit box; a bar without a detection closes beyond that box ± ½ATR → exit (up / down).
    After an exit, detections overlapping the exited box ≥ 50 % are the same structure seen again and are ignored
    until a close is back inside that box (± ½ATR). A same-direction exit ≤ BOX_COOL bars after the last one is not marked.
    Returns (bases, exits). Known at the bar's close; never revised later."""
    from .bases import _base_at, _pivots
    n = len(c)
    pl, ph = _pivots(l, cfg["k"], False), _pivots(h, cfg["k"], True)
    cur, bases, exits, gone = None, [], [], None
    last_mark = {"up": -10 ** 9, "down": -10 ** 9}
    ovl = lambda b, r: min(b["t"], r["t"]) - max(b["s"], r["s"]) >= 0.5 * min(b["t"] - b["s"], r["t"] - r["s"])
    for t in range(cfg["min_len"] - 1, n):
        b = _base_at(h, l, c, atr, pl, ph, t, cfg)
        if gone is not None and gone["floor"] - gone["tol"] <= c[t] <= gone["ceil"] + gone["tol"]:
            gone = None                                  # price is back inside the exited box → it may be a base again
        if b is not None and cur is None and gone is not None and ovl(b, gone):
            b = None                                     # the structure that was just left, seen again → not a new base
        if b is not None:
            if cur is not None:
                rep = cur["rep"]
                ov = min(b["t"], rep["t"]) - max(b["s"], rep["s"])
                same = (ov >= 0.5 * min(b["t"] - b["s"], rep["t"] - rep["s"])) or \
                       (abs(b["floor"] - rep["floor"]) <= 1.5 * b["atr"] and abs(b["ceil"] - rep["ceil"]) <= 1.5 * b["atr"])
            else:
                same = False
            if same:
                cur["last"] = t
                if b["t"] - b["s"] >= cur["rep"]["t"] - cur["rep"]["s"]:
                    cur["rep"] = b
            else:
                if cur is not None:
                    bases.append({**cur, "exit": None})
                cur = {"first": t, "last": t, "rep": b}
        elif cur is not None:
            r = cur["rep"]
            dr = "up" if c[t] > r["ceil"] + r["tol"] else "down" if c[t] < r["floor"] - r["tol"] else None
            if dr:
                if t - last_mark[dr] > BOX_COOL:
                    exits.append({"i": t, "dir": dr, "kind": "box"}); last_mark[dr] = t
                bases.append({**cur, "exit": (t, dr)})
                gone, cur = r, None
    if cur is not None:
        bases.append({**cur, "exit": None})
    return bases, exits


def _tri_pivot_lists(v, k, high: bool):
    """per bar t: the pivot list known at t (pivot p confirmed at p + k; a flat top/bottom = one pivot, the run's last bar)."""
    n = len(v); piv = []; known = [None] * n
    for t in range(n):
        p = t - k
        if p >= k:
            w = v[p - k:p + k + 1]
            if (v[p] >= w.max()) if high else (v[p] <= w.min()):
                if piv and p - piv[-1] <= k and v[p] == v[piv[-1]]:
                    piv[-1] = p
                else:
                    piv.append(p)
        known[t] = len(piv)
    return piv, known


def tri_causal(h, l, c, atr, k=TRI_K, min_len=TRI_MIN_LEN, max_len=TRI_MAX_LEN, last_j=TRI_LAST_J, min_touch=None):
    """△ the Triangles-tab rules (triangles.py constants), searched causally: on a bar that confirms a new pivot and with no
    live triangle, lines through two pivots of one side whose 2nd anchor is one of that side's `last_j` newest pivots,
    ≤ 1 close beyond between the anchors, unbroken since, no pivot 2×tol beyond, touches = pivots within tol (anchors
    included); every upper × lower pair that converges by the Triangles-tab rules is scored as there and the best one
    goes live. tol = clip(½ × median ATR% of the last 120 bars AS OF THAT BAR, 0.5 %, 3 %). Live → first close beyond a
    line by ½ tol = break (up / down); past the apex = expired. Returns (patterns, breaks)."""
    from .triangles import FLAT, CONV_MAX, MIN_TOUCH, MIN_EACH, STALE, MAX_VIOL, MIN_GAP, START_GAP, MAX_HEIGHT, TOP_LINES
    n = len(c)
    PH, kh = _tri_pivot_lists(h, k, True)
    PL, kl = _tri_pivot_lists(l, k, False)
    with np.errstate(divide="ignore", invalid="ignore"):
        ap = atr / c
    live, pats, brk = None, [], []
    prev_kh = prev_kl = 0

    def lines(P, m, v, upper, t, tol, pen):
        piv = P[:m]
        if len(piv) < 2:
            return []
        out = []
        for jj in range(max(1, len(piv) - last_j), len(piv)):
            J = piv[jj]
            for ii in range(jj - 1, -1, -1):
                I = piv[ii]
                if J - I > max_len:
                    break
                if J - I < MIN_GAP:
                    continue
                sl = (v[J] - v[I]) / (J - I)
                xs = np.arange(I + 1, t + 1)
                ln = v[I] + sl * (xs - I)
                bey = (c[I + 1:t + 1] > ln * (1 + pen)) if upper else (c[I + 1:t + 1] < ln * (1 - pen))
                mid = xs < J
                if bey[mid].sum() > MAX_VIOL or bey[~mid].any() or not (v[I] + sl * (t - I) > 0):
                    continue
                pp = np.array([p for p in piv if p >= I])
                lp = v[I] + sl * (pp - I)
                dev = (v[pp] - lp) / lp
                if not upper:
                    dev = -dev
                if (dev > 2 * tol).any():
                    continue
                out.append((int((np.abs(dev) <= tol).sum()), J, I, float(v[I]), sl))
        out.sort(key=lambda x: (-x[0], -x[1]))
        return out[:TOP_LINES]

    for t in range(n):
        new_h, new_l = kh[t] > prev_kh, kl[t] > prev_kl
        prev_kh, prev_kl = kh[t], kl[t]
        if live is not None:
            U = live["yu"] + live["su"] * (t - live["iu"]); D = live["yl"] + live["sl"] * (t - live["il"])
            if c[t] > U * (1 + live["pen"]):
                brk.append({"i": t, "dir": "up", "kind": "tri"}); live["end"] = (t, "up"); pats.append(live); live = None
            elif c[t] < D * (1 - live["pen"]):
                brk.append({"i": t, "dir": "down", "kind": "tri"}); live["end"] = (t, "down"); pats.append(live); live = None
            elif t > live["apex"]:
                live["end"] = (t, "expired"); pats.append(live); live = None
            continue
        if not (new_h or new_l) or t < 120:
            continue
        med = np.nanmedian(ap[t - 119:t + 1])
        tol = float(np.clip(0.5 * med, 0.005, 0.03)) if np.isfinite(med) else 0.015
        pen = 0.5 * tol
        Ul = lines(PH, kh[t], h, True, t, tol, pen)
        if not Ul:
            continue
        Dl = lines(PL, kl[t], l, False, t, tol, pen)
        best = None
        for tu, ju, iu, yu, su in Ul:
            for tl_, jl, il, yl, sl in Dl:
                s, a = min(iu, il), max(ju, jl)
                if not (ju > il and jl > iu) or a - s < min_len or a - s > max_len or abs(iu - il) > START_GAP * (a - s):
                    continue
                if tu < MIN_EACH or tl_ < MIN_EACH or tu + tl_ < (min_touch or MIN_TOUCH) or (t - a) > STALE * (a - s):
                    continue
                den = su - sl
                if den >= 0:
                    continue
                Us, Ls = yu + su * (s - iu), yl + sl * (s - il)
                Ua, La = yu + su * (a - iu), yl + sl * (a - il)
                w0, wa = Us - Ls, Ua - La
                if not (w0 > 0 and wa > 0 and wa <= CONV_MAX * w0 and Ls > 0):
                    continue
                apex = (yl - yu + su * iu - sl * il) / den
                if not (apex > a and t <= apex):
                    continue
                hs = max(iu, il)
                Uh, Lh = yu + su * (hs - iu), yl + sl * (hs - il)
                if not (Lh > 0):
                    continue
                height = (Uh - Lh) / Lh
                if not (2.5 * tol <= height <= MAX_HEIGHT):
                    continue
                score = min(tu + tl_, 12) + 3.0 * (a - s) / max_len + 2.0 * (1 - wa / w0)
                if best is None or score > best["score"]:
                    best = dict(score=score, s=s, a=a, t0=t, apex=apex, pen=pen, tol=tol, iu=iu, yu=yu, su=su, il=il, yl=yl, sl=sl,
                                tu=tu, tl=tl_)
        if best is not None:
            live = best
    if live is not None:
        live["end"] = None; pats.append(live)
    return pats, brk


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


def for_ticker(ticker: str, tf: str = "1d", lookback: int = 1000, window: int = WINDOW, algo: int = 2) -> dict:
    tf = tf if tf in ("1d", "1w") else "1d"
    lookback = int(max(300, min(lookback, 2500)))
    window = int(max(0, min(window, 20)))
    key = (ticker.upper(), tf, lookback, window, algo)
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

    boxes, tris = [], []
    if algo == 2:
        atr = g["atr_14"].to_numpy(float)
        bs, bx = box_causal(h, l, c, atr)
        for b in bs:
            r = b["rep"]; ex = b["exit"]
            boxes.append({"start": d[r["s"]], "end": d[ex[0]] if ex else d[b["last"]], "floor": round(r["floor"], 4),
                          "ceil": round(r["ceil"], 4), "status": ex[1] if ex else "inside", "break_date": d[ex[0]] if ex else None,
                          "seen_from": d[b["first"]], "height_pct": round((r["ceil"] / r["floor"] - 1) * 100, 1)})
        events += [{**e, "date": d[e["i"]]} for e in bx]
        ps, tb = tri_causal(h, l, c, atr, min_touch=TRI_TOUCH)
        for p in ps:
            e = p["end"][0] if p.get("end") else len(c) - 1
            st = p["end"][1] if p.get("end") else "forming"
            lu = lambda x: p["yu"] + p["su"] * (x - p["iu"]); ld = lambda x: p["yl"] + p["sl"] * (x - p["il"])
            tris.append({"status": st, "start": d[p["s"]], "last_touch": d[p["a"]], "seen_from": d[p["t0"]],
                         "break_date": d[e] if st in ("up", "down") else None, "touches": [p["tu"], p["tl"]],
                         "lines": [{"side": "upper", "points": [{"time": d[p["s"]], "value": round(lu(p["s"]), 4)}, {"time": d[e], "value": round(lu(e), 4)}]},
                                   {"side": "lower", "points": [{"time": d[p["s"]], "value": round(ld(p["s"]), 4)}, {"time": d[e], "value": round(ld(e), 4)}]}]})
        events += [{**e, "date": d[e["i"]]} for e in tb]
    else:
        try:
            for b in bases_for(ticker, tf=tf, lookback=lookback).get("bases", []):
                boxes.append({k: b.get(k) for k in ("start", "end", "floor", "ceil", "status", "break_date", "height_pct", "run_pct")})
                if b.get("status") in ("up", "down") and b.get("break_date") in pos:
                    events.append({"i": pos[b["break_date"]], "date": b["break_date"], "dir": b["status"], "kind": "box"})
        except Exception as e:
            log.warning("structure: bases failed for %s: %s", ticker, e)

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
           "params": {"tl_len": TL_LEN, "tl_mult": TL_MULT, "window": window, "algo": algo}}
    _CACHE[key] = (time.time(), out)
    return out
