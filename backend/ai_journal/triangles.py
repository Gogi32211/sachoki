"""
ai_journal/triangles.py — △ converging-trendline triangles and wedges (user, 2026-11-04: Gold 1D 2025, OKLO 1D 2025).

A WATCHLIST / reading layer, not a buy signal: breakouts over pivot trendlines were measured NULL before
(trendlines.py validation: cross-above descending resistance med −0.93, Zanger flag/pennant NULL). The one
compression edge that holds on 20 years is 🧱 Coil-Floor (range + absorption), so the scan also reports the
25-bar range for that reading.

Definition (bars ≤ as_of, all point-in-time — a pivot needs its k right-hand bars before it exists):
  pivots     k-bar fractal highs / lows (k per tf)
  upper line through two pivot highs, ≤ MAX_VIOL closes above it before its 2nd anchor, no pivot high more than
             2×tol above it, touches = pivot highs within tol of the line (anchors included)
  lower line the mirror on pivot lows
  triangle   an upper + lower line that CONVERGE: anchors interleave (each line's 2nd anchor after the other's 1st),
             width at the last anchor ≤ CONV_MAX × width at the start, apex after the last anchor, both lines
             together ≥ MIN_TOUCH touches, length min_len..max_len bars, height ≥ 2.5×tol
  break      the first close beyond either line (by pen = ½ tol) after the last anchor and before the apex;
             no break and today past the apex → expired (dropped)
  type       a line moving ≤ FLAT over the pattern is flat:  flat/up = ascending · down/flat = descending ·
             down/up = symmetric · down/down = falling wedge · up/up = rising wedge
"""
from __future__ import annotations

import logging
import time

import numpy as np
import pandas as pd
from numpy.lib.stride_tricks import sliding_window_view

from .spike_zones import INTRADAY, TFS, _dv_m, _load

log = logging.getLogger(__name__)

TF_CFG = {   # k = pivot half-window · min/max_len = bars from the first to the last anchor · lookback = bars loaded for a scan
    "1d": dict(k=3, min_len=15, max_len=250, lookback=420, recent=5, run=20),
    "4h": dict(k=3, min_len=15, max_len=250, lookback=420, recent=4, run=20),
    "1h": dict(k=4, min_len=21, max_len=350, lookback=520, recent=7, run=35),
    "1w": dict(k=2, min_len=8, max_len=104, lookback=200, recent=2, run=8),
}
FLAT = 0.03         # a line that moves ≤ 3 % over the pattern is flat
CONV_MAX = 0.75     # width at the last anchor ≤ 75 % of the width at the start
MIN_TOUCH = 6       # touches of both lines together
MIN_EACH = 3        # touches of each line (its two anchors + ≥ 1 more)
STALE = 0.5         # forming: bars since the last touch ≤ 50 % of the pattern length
MAX_VIOL = 1        # closes beyond a line between its two anchors
MIN_GAP = 4         # bars between a line's two anchors
START_GAP = 0.4     # the two lines' first anchors ≤ 40 % of the pattern length apart
MAX_HEIGHT = 1.0    # height (upper ÷ lower − 1 where both are anchored) ≤ 100 %
TOP_LINES = 40      # best lines kept per side before pairing
TYPES = {("flat", "up"): "ascending", ("down", "flat"): "descending", ("down", "up"): "symmetric",
         ("down", "down"): "falling_wedge", ("up", "up"): "rising_wedge"}

_CACHE: dict = {}
_TTL = 600


def _pivots(v: np.ndarray, k: int, is_high: bool) -> np.ndarray:
    n = len(v)
    if n < 2 * k + 1:
        return np.array([], int)
    w = sliding_window_view(v, 2 * k + 1)
    ext = w.max(1) if is_high else w.min(1)
    idx = np.flatnonzero(v[k:n - k] == ext) + k
    out = []
    for i in idx:                                       # a flat top/bottom → one pivot (the last bar of the run)
        if out and i - out[-1] <= k and v[i] == v[out[-1]]:
            out[-1] = i
        else:
            out.append(int(i))
    return np.array(out, int)


def _lines(v: np.ndarray, c: np.ndarray, piv: np.ndarray, upper: bool, tol: float, pen: float,
           max_len: int, lo_b: int, top: int = TOP_LINES) -> dict | None:
    """Every respected line through two pivots (vectorised over all pairs). lo_b: keep only lines whose break bar
    is ≥ lo_b (unbroken lines have b = n) — the scan passes n-1-recent, the chart 0."""
    n = len(c)
    if len(piv) < 2:
        return None
    a_i, b_i = np.triu_indices(len(piv), 1)
    I, J = piv[a_i], piv[b_i]
    keep = (J - I >= MIN_GAP) & (J - I <= max_len)
    I, J = I[keep], J[keep]
    if not len(I):
        return None
    y0 = v[I]
    slope = (v[J] - y0) / (J - I)
    T = np.arange(n)
    L = y0[:, None] + slope[:, None] * (T[None, :] - I[:, None])
    beyond = (c[None, :] > L * (1 + pen)) if upper else (c[None, :] < L * (1 - pen))
    viol = (beyond & (T[None, :] > I[:, None]) & (T[None, :] < J[:, None])).sum(1)
    aft = beyond & (T[None, :] > J[:, None])
    b = np.where(aft.any(1), aft.argmax(1), n)
    ok = (viol <= MAX_VIOL) & (b >= lo_b) & (L[np.arange(len(I)), np.minimum(b, n - 1)] > 0)
    if not ok.any():
        return None
    I, J, y0, slope, b, L = I[ok], J[ok], y0[ok], slope[ok], b[ok], L[ok]
    Lp = L[:, piv]
    with np.errstate(divide="ignore", invalid="ignore"):
        dev = (v[piv][None, :] - Lp) / Lp
    if not upper:
        dev = -dev
    inwin = (piv[None, :] >= I[:, None]) & (piv[None, :] < b[:, None]) & (Lp > 0)
    touch = (inwin & (np.abs(dev) <= tol)).sum(1)
    pierce = (inwin & (dev > 2 * tol)).sum(1)
    ok = pierce == 0
    if not ok.any():
        return None
    I, J, y0, slope, b, touch = I[ok], J[ok], y0[ok], slope[ok], b[ok], touch[ok]
    order = np.lexsort((-J, -touch))[:top]       # most touches, then the most recent 2nd anchor
    return dict(I=I[order], J=J[order], y=y0[order], s=slope[order], b=b[order], t=touch[order])


def _detect(h: np.ndarray, l: np.ndarray, c: np.ndarray, tol: float, cfg: dict, lo_b: int, max_out: int,
            top: int = TOP_LINES) -> list[dict]:
    n = len(c)
    pen = 0.5 * tol
    U = _lines(h, c, _pivots(h, cfg["k"], True), True, tol, pen, cfg["max_len"], lo_b, top)
    D = _lines(l, c, _pivots(l, cfg["k"], False), False, tol, pen, cfg["max_len"], lo_b, top)
    if U is None or D is None:
        return []
    iu, ju, yu, su, bu, tu = (U[k][:, None] for k in "IJysbt")
    il, jl, yl, sl, bl, tl = (D[k][None, :] for k in "IJysbt")
    s = np.minimum(iu, il)
    a = np.maximum(ju, jl)
    Us, Ls = yu + su * (s - iu), yl + sl * (s - il)
    Ua, La = yu + su * (a - iu), yl + sl * (a - il)
    w0, wa = Us - Ls, Ua - La
    hs = np.maximum(iu, il)                             # height where BOTH lines are anchored (no backward extension)
    Uh, Lh = yu + su * (hs - iu), yl + sl * (hs - il)
    den = su - sl
    with np.errstate(divide="ignore", invalid="ignore"):
        apex = (yl - yu + su * iu - sl * il) / den
        height = (Uh - Lh) / Lh
    b = np.minimum(bu, bl)
    end = np.where(b < n, b, n - 1)
    fresh = (b < n) | ((n - 1 - a) <= STALE * (a - s))   # a forming triangle the price no longer touches = stale
    ok = ((den < 0) & (w0 > 0) & (wa > 0) & (wa <= CONV_MAX * w0) & (apex > a) & (end <= apex)
          & (ju > il) & (jl > iu) & (np.abs(iu - il) <= START_GAP * (a - s))
          & fresh & (a - s >= cfg["min_len"]) & (a - s <= cfg["max_len"]) & (b > a)
          & (tu + tl >= MIN_TOUCH) & (tu >= MIN_EACH) & (tl >= MIN_EACH) & (Ls > 0) & (Lh > 0) & (height >= 2.5 * tol) & (height <= MAX_HEIGHT))
    if not ok.any():
        return []
    with np.errstate(divide="ignore", invalid="ignore"):
        conv = np.where(w0 > 0, wa / w0, 9.0)
    ui, li = np.nonzero(ok)
    score = (np.minimum(tu + tl, 12)[ui, li] + 3.0 * (a - s)[ui, li] / cfg["max_len"]
             + 2.0 * (1 - conv[ui, li]))
    picked: list[dict] = []
    for q in np.argsort(-score):
        x, y = ui[q], li[q]
        ss, ee = int(s[x, y]), int(end[x, y])
        if any(min(ee, p["e"]) - max(ss, p["s"]) > 0.3 * min(ee - ss, p["e"] - p["s"]) for p in picked):
            continue                                    # same price structure seen from another pair of lines
        picked.append(dict(s=ss, e=ee, a=int(a[x, y]), apex=float(apex[x, y]), b=int(b[x, y]),
                           up=(int(U["I"][x]), float(U["y"][x]), float(U["s"][x]), int(U["t"][x]), int(U["b"][x])),
                           dn=(int(D["I"][y]), float(D["y"][y]), float(D["s"][y]), int(D["t"][y]), int(D["b"][y])),
                           conv=float(conv[x, y]), height=float(height[x, y]), score=float(score[q])))
        if len(picked) >= max_out:
            break
    return picked


SPIKE_X, SPIKE_GAP = 3.0, 5   # 🔊 volume map (as 📦 Bases): spike = volume ≥ 3 × avg_vol_20d, spikes ≤ 5 bars apart = one episode


def _vol_map(h, l, c, vol, av, d, lu, ld, i0: int, i1: int) -> dict:
    """🔊 which line the volume worked on (user 2026-11-09: "triangle-shic, davinaxavdit romel xazze ufro aqtiuria").
    Episodes inside the pattern, before the break; one vote per episode = its biggest-volume bar. At that bar the width
    between the lines is split in quarters: lower = the bar reached the lower line's quarter (incl. a poke below it),
    upper = it reached the upper line's quarter without touching the lower one, middle = neither.
    ↑ = close in the upper half of the bar (buyers won), ↓ = lower half. Display only, untested."""
    idx = [i for i in range(i0, i1 + 1) if np.isfinite(av[i]) and av[i] > 0 and np.isfinite(vol[i]) and vol[i] >= SPIKE_X * av[i]]
    eps: list[list[int]] = []
    for i in idx:
        if eps and i - eps[-1][-1] <= SPIKE_GAP:
            eps[-1].append(i)
        else:
            eps.append([i])
    m = {"lower": [0, 0], "middle": [0, 0], "upper": [0, 0]}
    spikes = []
    for e in eps:
        i = max(e, key=lambda j: vol[j])
        q = max(lu(i) - ld(i), 0) / 4
        z = "lower" if l[i] <= ld(i) + q else ("upper" if h[i] >= lu(i) - q else "middle")
        rng = h[i] - l[i]
        up = rng <= 0 or (c[i] - l[i]) / rng >= 0.5
        m[z][0 if up else 1] += 1
        spikes.append({"date": d[i], "zone": z, "dir": "up" if up else "down", "x": round(float(vol[i] / av[i]), 1)})
    return {"vmap": m, "absorb_eps": m["lower"][0], "supply_eps": m["upper"][1], "spike_eps": len(eps), "spikes": spikes}


def _describe(p: dict, g: pd.DataFrame, tf: str) -> dict:
    run_n = TF_CFG[tf]["run"]
    n = len(g)
    h, l, c = (g[k].to_numpy(float) for k in ("high", "low", "close"))
    o = g.open.to_numpy(float); vol = g.volume.to_numpy(float); av = g.avg_vol_20d.to_numpy(float)
    d = g.date.astype(str).str[: 16 if tf in INTRADAY else 10].to_numpy()
    (iu, yu, su, tu, bu), (il, yl, sl, tl, bl) = p["up"], p["dn"]
    lu = lambda x: yu + su * (x - iu)
    ld = lambda x: yl + sl * (x - il)
    s, e, a, b = p["s"], p["e"], p["a"], p["b"]
    span = max(a - s, 1)
    du, dd = (lu(a) - lu(s)) / lu(s), (ld(a) - ld(s)) / ld(s)
    dir_ = lambda x: "flat" if abs(x) <= FLAT else ("up" if x > 0 else "down")
    typ = TYPES.get((dir_(du), dir_(dd)), "symmetric")
    last = c[-1]
    broke = b < n
    status = ("up" if bu <= bl else "down") if broke else "forming"
    out = {
        "type": typ, "status": status,
        "start": d[s], "last_touch": d[a], "end": d[e],
        "bars": int(e - s), "len_bars": int(a - s),
        "touches_up": tu, "touches_dn": tl,
        "upper_chg_pct": round(du * 100, 1), "lower_chg_pct": round(dd * 100, 1),
        "height_pct": round(p["height"] * 100, 1), "conv": round(p["conv"], 2),
        "progress": round((e - s) / (p["apex"] - s), 2) if p["apex"] > s else None,
        "apex_in_bars": round(p["apex"] - (n - 1), 1) if not broke else None,
        "upper_now": round(lu(n - 1), 4), "lower_now": round(ld(n - 1), 4),
        "close": round(float(last), 4),
        "prior_pct": round((c[s] / c[s - 60] - 1) * 100, 1) if s >= 60 and c[s - 60] > 0 else None,
        "score": round(p["score"], 2),
        "lines": [
            {"side": "upper", "points": [{"time": d[s], "value": round(lu(s), 4)}, {"time": d[e], "value": round(lu(e), 4)}]},
            {"side": "lower", "points": [{"time": d[s], "value": round(ld(s), 4)}, {"time": d[e], "value": round(ld(e), 4)}]},
        ],
    }
    out.update(_vol_map(h, l, c, vol, av, d, lu, ld, s, min(e, b - 1) if broke else min(e, n - 1)))
    if broke:
        line_b = lu(b) if status == "up" else ld(b)
        after = slice(b, min(n, b + run_n + 1))         # the move over the next `run` bars (not to today)
        out.update({
            "break_date": d[b], "bars_since_break": int(n - 1 - b),
            "break_vol_mult": round(float(vol[b] / av[b]), 2) if av[b] > 0 else None,
            "break_close_pct": round((c[b] / line_b - 1) * 100, 1),
            "break_gap": bool(o[b] > h[b - 1]) if status == "up" else bool(o[b] < l[b - 1]),
            "run_bars": run_n, "run_pct": round(((h[after].max() / line_b) - 1 if status == "up" else (l[after].min() / line_b) - 1) * 100, 1),
            "now_vs_line_pct": round((last / line_b - 1) * 100, 1),
            "continuation": (out["prior_pct"] is not None and (out["prior_pct"] > 0) == (status == "up")),
        })
    else:
        out.update({"dist_upper_pct": round((lu(n - 1) / last - 1) * 100, 1),
                    "dist_lower_pct": round((ld(n - 1) / last - 1) * 100, 1)})
    return _py(out)


def _py(o):
    """numpy scalars → Python (FastAPI's encoder chokes on numpy.bool_)."""
    if isinstance(o, dict):
        return {k: _py(v) for k, v in o.items()}
    if isinstance(o, list):
        return [_py(v) for v in o]
    return o.item() if isinstance(o, np.generic) else o


def _tol(g: pd.DataFrame) -> float:
    atr = g.atr_14.to_numpy(float); c = g.close.to_numpy(float)
    with np.errstate(divide="ignore", invalid="ignore"):
        ap = np.nanmedian((atr / c)[-120:])
    if not np.isfinite(ap):
        ap = 0.03
    return float(np.clip(0.5 * ap, 0.005, 0.03))


def _seam(g: pd.DataFrame) -> bool:
    o = g.open.to_numpy(float); c = g.close.to_numpy(float)
    jump = o[1:] / np.where(c[:-1] > 0, c[:-1], np.nan)
    with np.errstate(divide="ignore", invalid="ignore"):
        return bool(np.nanmax(np.abs(np.log(jump))) >= np.log(3)) if len(jump) else False


def scan(tf: str = "1d", recent: int | None = None, as_of: str | None = None) -> dict:
    tf = tf if tf in TFS else "1d"
    cfg = TF_CFG[tf]
    recent = cfg["recent"] if recent is None else int(recent)
    key = ("tri", tf, recent, as_of)
    hit = _CACHE.get(key)
    if hit and time.time() - hit[0] < _TTL:
        return hit[1]
    t0 = time.time()
    df = _load(tf, as_of, cfg["lookback"])
    end = pd.Timestamp(df.date.max()).normalize() if len(df) else None
    rows = []
    for tk, g in df.groupby("ticker", sort=False):
        n = len(g)
        if n < cfg["min_len"] + 2 * cfg["k"] + 5 or pd.Timestamp(g.date.iloc[-1]).normalize() < end:
            continue
        h, l, c = g.high.to_numpy(float), g.low.to_numpy(float), g.close.to_numpy(float)
        if not (np.isfinite(c).all() and c[-1] > 0):
            continue
        try:
            pats = _detect(h, l, c, _tol(g), cfg, n - 1 - recent, 1)
        except Exception as e:                           # one bad series must not kill the scan
            log.debug("triangles %s: %s", tk, e)
            continue
        if not pats:
            continue
        r = _describe(pats[0], g, tf)
        if r["status"] != "forming" and r["bars_since_break"] > recent:
            continue
        rng = c[-25:]
        atr = float(g.atr_14.iloc[-1] or 0)
        r.update({"ticker": tk, "dollar_vol_m": _dv_m(g.volume.to_numpy(float), c[-1], tf),
                  "atr_pct": round(atr / c[-1] * 100, 2) if c[-1] > 0 else None, "seam": _seam(g),
                  "range25_pct": round((h[-25:].max() / l[-25:].min() - 1) * 100, 1) if len(rng) == 25 else None})
        r.pop("spikes", None)                            # the list is for the chart (for_ticker); the scan keeps the counts
        rows.append(_py(r))
    rows.sort(key=lambda r: (r["status"] == "forming", r.get("bars_since_break", 0), -r["score"]))
    res = {"as_of": str(df.date.max())[:16 if tf in INTRADAY else 10] if len(df) else None, "tf": tf,
           "params": {**cfg, "recent": recent, "flat": FLAT, "conv_max": CONV_MAX, "min_touch": MIN_TOUCH, "min_each": MIN_EACH},
           "count": len(rows), "rows": rows, "secs": round(time.time() - t0, 1)}
    if len(_CACHE) > 8:
        _CACHE.clear()
    _CACHE[key] = (time.time(), res)
    return res


def _shift(p: dict, off: int) -> dict:
    q = dict(p, s=p["s"] + off, e=p["e"] + off, a=p["a"] + off, b=p["b"] + off, apex=p["apex"] + off)
    for side in ("up", "dn"):
        i, y, sl, t, b = p[side]
        q[side] = (i + off, y, sl, t, b + off)
    return q


CHUNK, STEP = 800, 400   # history search: windows of 800 bars every 400 (one window would need a pairs × 5000-bar matrix)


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


def track_causal(h, l, c, atr, k=3, min_len=15, max_len=250, last_j=3, min_touch=None):
    """△ the Triangles-tab rules, searched causally (2026-12-06 — the same search as the 🧩 Struct layer and the TradingView
    script "261206 Structure Confluence"): on a bar that confirms a new pivot and with no
    live triangle, lines through two pivots of one side whose 2nd anchor is one of that side's `last_j` newest pivots,
    ≤ 1 close beyond between the anchors, unbroken since, no pivot 2×tol beyond, touches = pivots within tol (anchors
    included); every upper × lower pair that converges by the Triangles-tab rules is scored as there and the best one
    goes live. tol = clip(½ × median ATR% of the last 120 bars AS OF THAT BAR, 0.5 %, 3 %). Live → first close beyond a
    line by ½ tol = break (up / down); past the apex = expired. Returns (patterns, breaks)."""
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
                with np.errstate(invalid="ignore", divide="ignore"):   # a 0.0 low (bad print) → NaN = not a touch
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
                                tu=tu, tl=tl_, height=height, conv=wa / w0)
        if best is not None:
            live = best
    if live is not None:
        live["end"] = None; pats.append(live)
    return pats, brk


def for_ticker(ticker: str, tf: str = "1d", lookback: int = 1000, as_of: str | None = None, max_out: int = 60) -> dict:
    """Chart + history list: every triangle / wedge of the last `lookback` bars (newest first), found CAUSALLY (track_causal) —
    a pattern is shown only if it was a valid, live triangle on some bar before its break, with the tolerance known on that
    bar; past the apex without a break = expired (not listed, as before). Replaces the hindsight selection
    (for_ticker_hindsight: best-scoring patterns over 800-bar windows, tolerance from the last 120 bars of the whole load) whose
    historical breaks flattered up-breaks: 150 liquid tickers 2021-26, raw 20 bars after the break +4.2 % vs causal +1.4 %."""
    tf = tf if tf in TFS else "1d"
    cfg = TF_CFG[tf]
    g = _load(tf, as_of, lookback, ticker.upper())
    if len(g) < cfg["min_len"] + 2 * cfg["k"] + 5:
        return {"ticker": ticker.upper(), "tf": tf, "bars": int(len(g)), "patterns": []}
    g = g.reset_index(drop=True)
    n = len(g)
    h, l, c, atr = (g[k].to_numpy(float) for k in ("high", "low", "close", "atr_14"))
    pats, _ = track_causal(h, l, c, atr, k=cfg["k"], min_len=cfg["min_len"], max_len=cfg["max_len"])
    picked = []
    for p in pats:
        end = p.get("end")
        if end is not None and end[1] == "expired":
            continue
        b = end[0] if end is not None else n
        st = end[1] if end is not None else "forming"
        picked.append(dict(s=p["s"], e=b if b < n else n - 1, a=p["a"], apex=p["apex"], b=b,
                           up=(p["iu"], p["yu"], p["su"], p["tu"], b if st == "up" else n),
                           dn=(p["il"], p["yl"], p["sl"], p["tl"], b if st == "down" else n),
                           conv=p["conv"], height=p["height"], score=p["score"]))
    picked = picked[-max_out:]
    out = sorted((_describe(p, g, tf) for p in picked), key=lambda r: r["start"], reverse=True)
    return {"ticker": ticker.upper(), "tf": tf, "bars": n, "first_bar": str(g.date.iloc[0])[:16 if tf in INTRADAY else 10],
            "tol_pct": round(_tol(g) * 100, 2), "patterns": out, "causal": True}


def for_ticker_hindsight(ticker: str, tf: str = "1d", lookback: int = 1000, as_of: str | None = None, max_out: int = 60) -> dict:
    """⚠️ HINDSIGHT — the pre-2026-12-06 chart history, kept only for audits (research_out/structure_confluence_desc/converge.py).
    Chart: every non-overlapping triangle / wedge of the last `lookback` bars (newest first). Long histories are searched
    in overlapping windows; a pattern still unbroken at a window's end is taken only from the window that ends today."""
    tf = tf if tf in TFS else "1d"
    cfg = TF_CFG[tf]
    g = _load(tf, as_of, lookback, ticker.upper())
    if len(g) < cfg["min_len"] + 2 * cfg["k"] + 5:
        return {"ticker": ticker.upper(), "tf": tf, "bars": int(len(g)), "patterns": []}
    g = g.reset_index(drop=True)
    n = len(g); tol = _tol(g)
    h, l, c = (g[k].to_numpy(float) for k in ("high", "low", "close"))
    cands: list[dict] = []
    st = 0
    while True:
        e = min(st + CHUNK, n)
        for p in _detect(h[st:e], l[st:e], c[st:e], tol, cfg, 0, 25, 200):
            if p["b"] >= e - st and e < n:
                continue                                 # unbroken here — its real break (or forming state) is in a later window
            cands.append(_shift(p, st))
        if e >= n:
            break
        st += STEP
    picked: list[dict] = []
    for p in sorted(cands, key=lambda p: -p["score"]):
        if any(min(p["e"], q["e"]) - max(p["s"], q["s"]) > 0.3 * min(p["e"] - p["s"], q["e"] - q["s"]) for q in picked):
            continue
        picked.append(p)
        if len(picked) >= max_out:
            break
    out = sorted((_describe(p, g, tf) for p in picked), key=lambda r: r["start"], reverse=True)
    return {"ticker": ticker.upper(), "tf": tf, "bars": n, "first_bar": str(g.date.iloc[0])[:16 if tf in INTRADAY else 10],
            "tol_pct": round(tol * 100, 2), "patterns": out}
