"""
backend/elliott.py — 〽️ EW: automatic Elliott-wave phase + the likely next swing (HH / HL / LH / LL) + Fibonacci zones.
User 2026-12-11: "modi exla chvens apps vaswavlot fibonachi … calke xazi … romel fazaSi imyofeba … HH, LL, LH, HL … tableshic …
calke grafikzec" → choices: ATR zigzag, Elliott rule + 20-year %, chart = wave numbers + HH/HL + Fibonacci zones + invalidation.

DISPLAY / DESCRIPTION ONLY. An automatic count is one possible reading, not the truth. Fibonacci levels are not better
support / resistance than any other swing level in our data (FIB_SR_V1, 2026-12-11, 0/2 STOP).

Swings: causal ATR zigzag — a leg ends when price reverses K × ATR14 (Wilder) from its extreme; the pivot is KNOWN on that
reversal bar (conf), never earlier.

Count at bar t (only bars <= t): the confirmed pivots + the running extreme of the current leg. Anchor = the EARLIEST of the last
9 pivots that is the extreme of everything after it (a low below all later lows → ↑ count, a high above all later highs → ↓ count)
and gives a count that passes the rules within 8 legs:
    legs 1-5 = impulse 1-2-3-4-5, legs 6-8 = A-B-C
    rule 1  wave 2 does not pass the start (built into the anchor)        rule 3  wave 4 does not enter wave 1's zone
    rule 2  wave 3 is not the shortest of 1 / 3 / 5                         wave 3 ends beyond wave 1
    B: at most 138.2 % of A (expanded flat limit)
Next swing = the pivot that will end the current leg, named against the previous same-kind pivot (HH / LH for highs,
HL / LL for lows). Elliott's expectation: 2 → HL, 3 → HH, 4 → HL, 5 → HH, B → LH, C → LL (mirrored in a ↓ count); 1 and A have
no rule. "✓" = already decided (the running extreme is past the reference). % = how often that happened, 2004-2021, all
liquid lake stocks, undecided bars only (data/elliott_table.json, python elliott.py build).

2026-12-12: the APP uses the v2 counting (elliott_v2.py: protected-swing corrections, count lock, contracting diagonals, AUTO
degree 2/3/5×ATR) for b.ew (2×) / b.ew3 (3×) / b.ewa (auto), the chart (k = 0 → auto) and the Ultra store, with its own tables
(data/elliott_table_v2_k{2,3,5}.json, python elliott_v2.py build). run()/state_at() here stay as v1 (comparison, tests).
"""
from __future__ import annotations

import json
import os
import time

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
TABLE = os.path.join(ROOT, "data", "elliott_table.json")
TABLE_K3 = os.path.join(ROOT, "data", "elliott_table_k3.json")
K = 2.0                    # reversal size in ATR14 (default); 3.0 = the calmer, bigger-degree variant (user 2026-12-11: both, selectable)
KS = (2.0, 3.0)
LOOK = 2500                # history used for the count (the Superchart 1D depth)
MAXLEG = 8
WAVE = {1: "1", 2: "2", 3: "3", 4: "4", 5: "5", 6: "A", 7: "B", 8: "C"}
# Elliott's expectation for the pivot that ends leg n, in the count's own direction: +1 = beyond the reference, -1 = short of it
RULE = {1: 0, 2: 1, 3: 1, 4: 1, 5: 1, 6: 0, 7: -1, 8: -1}


def atr14(h: np.ndarray, l: np.ndarray, c: np.ndarray) -> np.ndarray:
    n = len(c)
    tr = np.empty(n)
    tr[0] = h[0] - l[0]
    if n > 1:
        pc = c[:-1]
        tr[1:] = np.maximum(h[1:] - l[1:], np.maximum(np.abs(h[1:] - pc), np.abs(l[1:] - pc)))
    a = np.empty(n)
    run = 0.0
    for i in range(n):                       # expanding mean for the first 14 bars, then Wilder
        if i < 14:
            run += tr[i]
            a[i] = run / (i + 1)
        else:
            a[i] = (a[i - 1] * 13 + tr[i]) / 14
    return a


def zigzag(h: np.ndarray, l: np.ndarray, c: np.ndarray, k: float = K):
    """Causal ATR zigzag. Returns (pivots, dirn, ext_i, ext_p, npiv):
    pivots = list of (pivot_bar, confirm_bar, price, kind +1 high / -1 low); per bar t: leg direction (+1 rising, -1 falling,
    0 undecided), the running extreme of the current leg and how many pivots are confirmed at t."""
    n = len(c)
    a = atr14(h, l, c)
    piv = []
    dirn_a = np.zeros(n, np.int8); ei = np.zeros(n, np.int64); ep = np.zeros(n); npv = np.zeros(n, np.int64)
    d = 0; hi, hi_i, lo, lo_i = h[0], 0, l[0], 0; ext, ext_i = 0.0, 0
    for t in range(n):
        thr = k * a[t]
        if d == 0:
            if h[t] > hi:
                hi, hi_i = h[t], t
            if l[t] < lo:
                lo, lo_i = l[t], t
            if hi - lo >= thr and t > 0:
                if hi_i < lo_i:
                    piv.append((hi_i, t, hi, 1)); d, ext, ext_i = -1, lo, lo_i
                elif lo_i < hi_i:
                    piv.append((lo_i, t, lo, -1)); d, ext, ext_i = 1, hi, hi_i
        elif d == 1:
            if h[t] >= ext:
                ext, ext_i = h[t], t
            elif ext - l[t] >= thr:
                piv.append((ext_i, t, ext, 1)); d, ext, ext_i = -1, l[t], t
        else:
            if l[t] <= ext:
                ext, ext_i = l[t], t
            elif h[t] - ext >= thr:
                piv.append((ext_i, t, ext, -1)); d, ext, ext_i = 1, h[t], t
        dirn_a[t] = d; ei[t] = ext_i; ep[t] = ext; npv[t] = len(piv)
    return piv, dirn_a, ei, ep, npv


def _valid(x: list, n: int) -> bool:
    """x = prices of the count in its own direction (↓ counts are negated), x[0] = anchor, x[n] = running extreme."""
    if n >= 4 and x[3] <= x[1]:
        return False                                     # wave 3 must end beyond wave 1
    if n >= 4 and x[4] <= x[1]:
        return False                                     # rule 3: wave 4 does not enter wave 1's zone
    if n >= 5:
        l1, l3, l5 = x[1] - x[0], x[3] - x[2], x[5] - x[4]
        if l3 < l1 and l3 < l5:
            return False                                 # rule 2: wave 3 is not the shortest
    if n >= 7 and x[7] > x[5] + 0.382 * (x[5] - x[6]):
        return False                                     # B at most 138.2 % of A
    return True


def count(points: list):
    """points = [(bar, price, kind)] alternating, the last one = the running extreme. → (anchor index, s, n) or None."""
    m = len(points)
    if m < 2:
        return None
    for i in range(max(0, m - 1 - MAXLEG), m - 1):
        kind = points[i][2]
        s = 1 if kind == -1 else -1                      # a low anchor → ↑ count, a high anchor → ↓ count
        x0 = s * points[i][1]
        if any(s * p[1] < x0 for p in points[i + 1:] if p[2] == kind):
            continue                                     # the anchor must be the extreme of everything after it
        n = m - 1 - i
        x = [s * p[1] for p in points[i:]]
        if _valid(x, n):
            return i, s, n
    return None


def _name(tx_high: bool, higher: bool, s: int) -> str:
    """Swing name from the count's own frame: tx_high = a high in the count's direction, higher = beyond the reference."""
    if s == 1:
        return ("HH" if higher else "LH") if tx_high else ("HL" if higher else "LL")
    return ("LL" if higher else "HL") if tx_high else ("LH" if higher else "HH")


def fib_levels(x: list, n: int, s: int) -> tuple:
    """Fibonacci zones of the current leg and the invalidation price (in real prices)."""
    L, inv = [], None
    if n == 1:
        inv = x[0]
    elif n == 2:
        L = [(f"2: {r * 100:.1f}%", x[1] - r * (x[1] - x[0])) for r in (0.5, 0.618, 0.786)]; inv = x[0]
    elif n == 3:
        L = [(f"3: {r:g}×1", x[2] + r * (x[1] - x[0])) for r in (1.0, 1.618, 2.618)]; inv = x[2]
    elif n == 4:
        L = [(f"4: {r * 100:.1f}%", x[3] - r * (x[3] - x[2])) for r in (0.236, 0.382, 0.5)]; inv = x[1]
    elif n == 5:
        L = [("5=1", x[4] + (x[1] - x[0])), ("5: 0.618×(0→3)", x[4] + 0.618 * (x[3] - x[0])),
             ("5: 1.618×1", x[4] + 1.618 * (x[1] - x[0]))]
        if x[3] - x[2] < x[1] - x[0]:
            L.append(("5 max (წესი 2)", x[4] + (x[3] - x[2])))
        inv = x[4]
    elif n == 6:
        L = [(f"A: {r * 100:.1f}%", x[5] - r * (x[5] - x[0])) for r in (0.382, 0.5, 0.618)] + [("A: ტალღა 4", x[4])]
        inv = x[5]
    elif n == 7:
        L = [(f"B: {r * 100:.1f}%", x[6] + r * (x[5] - x[6])) for r in (0.5, 0.618, 0.786, 1.0)]
        inv = x[5] + 0.382 * (x[5] - x[6])
    elif n == 8:
        L = [(f"C: {r:g}×A", x[7] - r * (x[5] - x[6])) for r in (0.618, 1.0, 1.618)]; inv = x[7]
    return [(lab, s * v) for lab, v in L], (s * inv if inv is not None else None)


def state_at(piv: list, j: int, d: int, ext_i: int, ext: float):
    """The count at a bar where j pivots are confirmed and the current leg (direction d) has its extreme at (ext_i, ext)."""
    if d == 0 or j == 0:
        return None
    lo = max(0, j - MAXLEG - 1)
    pts = [(p[0], p[2], p[3]) for p in piv[lo:j]] + [(ext_i, ext, d)]
    r = count(pts)
    if r is None:
        return None
    i, s, n = r
    x = [s * p[1] for p in pts[i:]]
    tx_high = (n % 2 == 1)                               # legs 1, 3, 5, 7 (B) end at a high in the count's own frame
    ref = s * pts[-3][1] if len(pts) >= 3 else None      # the previous same-kind zigzag pivot
    dec = 0
    if ref is not None:
        if tx_high and x[-1] > ref:
            dec = 1                                      # already beyond: the leg ends 'higher' whatever comes next
        elif (not tx_high) and x[-1] < ref:
            dec = -1                                     # a low already below the reference: 'lower' is decided
    fib, inv = fib_levels(x, n, s)
    return {"s": s, "n": n, "anchor": pts[i][0], "pts": pts[i:], "tx_high": tx_high, "ref": None if ref is None else s * ref,
            "dec": dec, "fib": fib, "inv": inv}


def _table(k: float = K) -> dict:
    try:
        with open(TABLE if k == 2.0 else TABLE_K3) as f:
            return json.load(f)
    except Exception:
        return {}


def describe(st: dict, T: dict, tf: str = "1d") -> dict:
    """Compact per-bar record: d (↑/↓), w (wave), nx (swing name), ok (decided), p (% from the table), np (table n), inv, fib."""
    s, n = st["s"], st["n"]
    out = {"d": "↑" if s == 1 else "↓", "w": WAVE[n], "inv": round(st["inv"], 4) if st["inv"] is not None else None,
           "fib": [[lab, round(v, 4)] for lab, v in st["fib"]]}
    if st["dec"]:
        out["nx"] = _name(st["tx_high"], st["dec"] == 1, s); out["ok"] = 1
        return out
    cell = (T.get("cells" if tf == "1d" else "cells_1w") or {}).get(f"{s}:{n}")
    rule = RULE[n]
    if cell and cell.get("n", 0) >= (200 if tf == "1d" else 100):
        ph = cell["p_higher"]
        higher = (rule == 1) if rule else (ph >= 0.5)
        out["p"] = round(100 * (ph if higher else 1 - ph)); out["np"] = cell["n"]
    else:
        higher = (rule == 1) if rule else True
    out["nx"] = _name(st["tx_high"], higher, s)
    if not rule:
        out["guess"] = 1                                  # no Elliott rule for this leg (1, A) — the more frequent outcome
    return out


def run(h: np.ndarray, l: np.ndarray, c: np.ndarray, from_bar: int = 0, T: dict | None = None, tf: str = "1d", k: float = K):
    """Per-bar records for bars >= from_bar, plus the zigzag pivots and the last bar's full state (for the chart)."""
    T = _table(k) if T is None else T
    piv, dirn, ei, ep, npv = zigzag(h, l, c, k)
    recs = [None] * len(c)
    last = None
    for t in range(from_bar, len(c)):
        st = state_at(piv, int(npv[t]), int(dirn[t]), int(ei[t]), float(ep[t]))
        if st is not None:
            recs[t] = describe(st, T, tf)
        if t == len(c) - 1:
            last = st
    # ↺ABC (known on bar t): the bar before was wave 4 and bar t entered wave 1's zone — rule 3 broke, so the "1-2-3" was not an
    # impulse; in Elliott's reading it was an A-B-C correction (the "3 or C?" dilemma resolved in favour of C)
    for t in range(max(from_bar, 1), len(c)):
        p = recs[t - 1]
        if p and p["w"] == "4" and p["inv"] is not None and ((p["d"] == "↑" and l[t] <= p["inv"]) or (p["d"] == "↓" and h[t] >= p["inv"])):
            recs[t] = {**(recs[t] or {}), "abc": p["d"]}
    return recs, piv, last


# ── /api/bar_signals tf=1d ────────────────────────────────────────────────────────────────────────────────────────────────
def _history(ticker: str, tf: str = "1d"):
    try:
        import sys
        sys.path.insert(0, HERE)
        from ai_journal.spike_zones import _load
        df = _load(tf, None, LOOK, ticker.upper())
        if df is None or df.empty:
            return None
        df = df.sort_values("date")
        return ([str(d)[:10] for d in df.date], df.high.to_numpy(float), df.low.to_numpy(float), df.close.to_numpy(float))
    except Exception:
        return None


def _series(result: list, ticker: str, tf: str = "1d"):
    """The Superchart bars, warmed up with the stored history before the first shown bar (same count for any depth)."""
    d = [str(b.get("date"))[:10] for b in result]
    h = [float(b.get("high")) for b in result]; lo = [float(b.get("low")) for b in result]; c = [float(b.get("close")) for b in result]
    H = _history(ticker, tf) if ticker else None
    if H is not None:
        hd, hh, hl, hc = H
        k = int(np.searchsorted(np.array(hd), d[0]))     # stored bars strictly before the first shown bar
        same_basis = k < len(hd) and hd[k] == d[0] and abs(hc[k] / c[0] - 1) < 0.02
        if k > 0 and same_basis:
            return hd[:k] + d, np.r_[hh[:k], h], np.r_[hl[:k], lo], np.r_[hc[:k], c], k
    return d, np.array(h), np.array(lo), np.array(c), 0


def attach_bars(result: list, ticker: str = "", tf: str = "1d") -> None:
    """b["ew"] on every bar with a count (known at the bar's close); 1D and 1W."""
    if not result or len(result) < 30 or tf not in ("1d", "1w"):
        return
    try:
        _, h, l, c, k = _series(result, ticker, tf)
    except (TypeError, ValueError):
        return
    if np.isnan(h).any() or np.isnan(l).any():
        return
    import elliott_v2 as V                               # 2026-12-12: v2 counting (protected swing, lock, diagonal) + AUTO degree
    for field, recs in (("ew", V.run_v2(h, l, c, k=2.0, from_bar=k, tf=tf)[0]), ("ew3", V.run_v2(h, l, c, k=3.0, from_bar=k, tf=tf)[0]),
                        ("ewa", V.run_auto(h, l, c, from_bar=k, tf=tf))):
        for i, b in enumerate(result):
            r = recs[k + i]
            if r is not None:
                b[field] = r


def _with_live(ticker: str, d: list, h, l, c, tf: str = "1d"):
    """Append the Massive bars newer than the stored history (today's forming bar), as the Superchart row sees them; only when
    the overlap bar agrees (same price basis)."""
    try:
        import sys
        sys.path.insert(0, HERE)
        from data import fetch_ohlcv
        df = fetch_ohlcv(ticker.upper(), interval="1d" if tf == "1d" else "1wk", bars=10)
        if df is None or df.empty:
            return d, h, l, c
        cols = {k.lower(): k for k in df.columns}
        idx = [str(x)[:10] for x in (df[cols["date"]] if "date" in cols else df.index)]
        lc = df[cols["close"]].to_numpy(float); lh = df[cols["high"]].to_numpy(float); ll = df[cols["low"]].to_numpy(float)
        if d[-1] not in idx or abs(lc[idx.index(d[-1])] / c[-1] - 1) > 0.02:
            return d, h, l, c
        new = [i for i, x in enumerate(idx) if x > d[-1]]
        if not new:
            return d, h, l, c
        return d + [idx[i] for i in new], np.r_[h, lh[new]], np.r_[l, ll[new]], np.r_[c, lc[new]]
    except Exception:
        return d, h, l, c


def chart(ticker: str, limit: int = 700, tf: str = "1d", k: float = K) -> dict:
    """Today's count for the chart overlay: zigzag pivots (HH/HL/LH/LL), wave numbers of the current count, Fibonacci zones,
    invalidation line and the likely next swing at the last bar. Pivots sit on their pivot bars (today's view, not history)."""
    tf = tf if tf in ("1d", "1w") else "1d"
    H = _history(ticker, tf)
    if H is None:
        return {"ticker": ticker.upper(), "pivots": [], "error": "no bars"}
    d, h, l, c = H
    d, h, l, c = _with_live(ticker, d, h, l, c, tf)
    import elliott_v2 as V                               # 2026-12-12: v2 counting; k = 0 → AUTO (the K the last bar's auto record uses)
    auto = float(k) == 0
    if auto:
        ra = V.run_auto(h, l, c, from_bar=len(c) - 1, tf=tf)[-1]
        k = float(ra["k"]) if ra and ra.get("k") else 2.0
    else:
        k = float(k) if float(k) in (2.0, 3.0, 5.0) else 2.0
    piv, dirn, ei, ep, npv = zigzag(h, l, c, k)
    t = len(c) - 1
    recs, _, st = V.run_v2(h, l, c, k=k, from_bar=max(0, len(c) - limit - 1), tf=tf)
    first = d[max(0, len(d) - limit)]
    pivots = []
    last_kind = {1: None, -1: None}
    for ix, (pi, ci, pr, kd) in enumerate(piv):
        prev = last_kind[kd]
        name = None if prev is None else (("HH" if pr > prev else "LH") if kd == 1 else ("HL" if pr > prev else "LL"))
        last_kind[kd] = pr
        if d[pi] < first:
            continue
        rec = {"date": d[pi], "price": round(pr, 4), "kind": kd, "hl": name, "known": d[ci]}
        # the wave its own leg was counted as while it was running (the last bar before the confirmation, when this pivot was the
        # leg's extreme) — known then, never relabelled later
        b = ci - 1
        sc = recs[b] if b >= 0 and int(ei[b]) == pi else None
        if sc is not None and sc.get("w"):
            rec["wave"] = sc["w"]
            rec["wd"] = sc["d"]
            if sc.get("m") == "corr":
                rec["corr"] = 1
        pivots.append(rec)
    zig = [{"date": x["date"], "price": x["price"]} for x in pivots]
    if dirn[t] != 0 and (not zig or d[int(ei[t])] > zig[-1]["date"]):
        zig.append({"date": d[int(ei[t])], "price": round(float(ep[t]), 4)})
    abc = [{"date": d[i], "d": r["abc"]} for i, r in enumerate(recs) if r and r.get("abc") and d[i] >= first]
    out = {"ticker": ticker.upper(), "tf": tf, "last": d[t], "k_atr": k, "auto": auto, "engine": "v2", "pivots": pivots, "zig": zig,
           "abc": abc, "count": None}
    if st is not None and recs[t] is not None and recs[t].get("w"):
        rec = {kk: v for kk, v in recs[t].items() if kk != "abc"}
        lab = V.CORR if st.get("mode") == "corr" else WAVE
        waves = []
        for j, (bi, pr, kd) in enumerate(st["pts"]):
            waves.append({"date": d[bi], "price": round(pr, 4), "label": "0" if j == 0 else lab[j], "tentative": j == len(st["pts"]) - 1})
        out["count"] = {**rec, "waves": waves, "ext_date": d[int(ei[t])], "ext": round(float(ep[t]), 4)}
    return out


# ── 20-year table ─────────────────────────────────────────────────────────────────────────────────────────────────────────
def _scan_ticker(args):
    """Counts (s, n, era, higher) over the undecided bars of one series whose leg end is known."""
    h, l, c, keep, era, k = args
    piv, dirn, ei, ep, npv = zigzag(h, l, c, k)
    out: dict = {}
    for t in np.flatnonzero(keep):
        j = int(npv[t])
        if j >= len(piv) or j < 2:
            continue
        st = state_at(piv, j, int(dirn[t]), int(ei[t]), float(ep[t]))
        if st is None or st["dec"]:
            continue
        higher = st["s"] * piv[j][2] > st["s"] * piv[j - 2][2]       # the pivot that ends the leg vs the previous same-kind one
        key = (st["s"], st["n"], int(era[t]), bool(higher))
        out[key] = out.get(key, 0) + 1
    return out


def _cells(h, l, c, keep, era, starts, ends, workers: int, min_len: int = 60, k: float = K):
    """(direction, wave) → P(the leg ends beyond its reference), fitted on 2004-21 with per-era rates (2022-26 shown only)."""
    import multiprocessing as mp
    jobs = [(h[s:e], l[s:e], c[s:e], keep[s:e], era[s:e], k) for s, e in zip(starts, ends) if keep[s:e].any() and e - s >= min_len]
    with mp.get_context("fork").Pool(workers) as pool:
        res = pool.map(_scan_ticker, jobs, chunksize=50)
    tot: dict = {}
    for r in res:
        for k_, v in r.items():
            tot[k_] = tot.get(k_, 0) + v
    names = {0: "2004-12", 1: "2013-21", 2: "2022-26"}
    cells = {}
    for s_ in (1, -1):
        for n_ in range(1, MAXLEG + 1):
            eras, nh, nn = {}, 0, 0
            for e_ in (0, 1, 2):
                a, b = tot.get((s_, n_, e_, True), 0), tot.get((s_, n_, e_, False), 0)
                if a + b:
                    eras[names[e_]] = {"p_higher": round(a / (a + b), 4), "n": a + b}
                if e_ < 2:
                    nh += a; nn += a + b
            if nn:
                cells[f"{s_}:{n_}"] = {"p_higher": round(nh / nn, 4), "n": nn, "eras": eras}
    return cells, sum(v for (s_, n_, e_, hi), v in tot.items() if e_ < 2)


def build(workers: int = 6, k: float = K) -> None:
    """Fit P(the leg ends beyond its reference) per (direction, wave) on the analytics lake, 2004-2021 (also 2022-26 shown)."""
    import pandas as pd
    import pyarrow.parquet as pq
    t0 = time.time()
    lake = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"
    T = pq.read_table(lake, columns=["ticker", "d", "high", "low", "close", "volume"], read_dictionary=["ticker"]).to_pandas()
    T["d"] = pd.to_datetime(T.d)
    tk = T.ticker.cat.codes.to_numpy()
    starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], len(T)]
    h = T.high.to_numpy(float); l = T.low.to_numpy(float); c = T.close.to_numpy(float)
    keep = ((T.d >= "2004-01-02") & (c >= 3) & (c * T.volume.to_numpy(float) >= 1e6)).to_numpy()
    yr = T.d.dt.year.to_numpy()
    era = np.where(yr <= 2012, 0, np.where(yr <= 2021, 1, 2)).astype(np.int8)
    print(f"lake {len(T):,} rows, {len(starts):,} series, kept bars {keep.sum():,} ({time.time() - t0:.0f}s)", flush=True)
    cells, fit_bars = _cells(h, l, c, keep, era, starts, ends, workers, k=k)
    # 1W: the same lake bars grouped into Monday-Sunday weeks (high = max, low = min, close = the week's last close)
    day = T.d.values.astype("datetime64[D]").astype("int64")
    wk = (day + 3) // 7
    brk = np.r_[True, (tk[1:] != tk[:-1]) | (wk[1:] != wk[:-1])]
    ws = np.flatnonzero(brk); we = np.r_[ws[1:], len(T)] - 1
    Wh = np.maximum.reduceat(h, ws); Wl = np.minimum.reduceat(l, ws); Wc = c[we]
    Wdv = np.add.reduceat(c * T.volume.to_numpy(float), ws)
    Wtk = tk[ws]; Wyr = yr[we]
    Wkeep = (Wyr >= 2004) & (Wc >= 3) & (Wdv >= 5e6)
    Wera = np.where(Wyr <= 2012, 0, np.where(Wyr <= 2021, 1, 2)).astype(np.int8)
    W_st = np.r_[0, np.flatnonzero(Wtk[1:] != Wtk[:-1]) + 1]; W_en = np.r_[W_st[1:], len(Wtk)]
    print(f"1W: {len(Wtk):,} weekly bars, kept {Wkeep.sum():,} ({time.time() - t0:.0f}s)", flush=True)
    cells_w, fit_w = _cells(Wh, Wl, Wc, Wkeep, Wera, W_st, W_en, workers, min_len=30, k=k)
    out = {"built": time.strftime("%Y-%m-%d %H:%M"), "k_atr": k, "fit": "2004-01-02..2021-12-31, lake close >= 3, $vol >= 1M "
           "(1W: weekly $vol >= 5M), undecided bars", "bars": int(fit_bars), "cells": cells, "bars_1w": int(fit_w), "cells_1w": cells_w}
    path = TABLE if k == 2.0 else TABLE_K3
    with open(path + ".tmp", "w") as f:
        json.dump(out, f, indent=1, ensure_ascii=False)
    os.replace(path + ".tmp", path)
    print(json.dumps(out, indent=1, ensure_ascii=False))
    print(f"done {time.time() - t0:.0f}s", flush=True)


# ── nightly store → Ultra (1D + 1W state at each ticker's last bar) ───────────────────────────────────────────────────────
STORE = os.path.join(ROOT, "data", "elliott_state.parquet")
META = os.path.join(ROOT, "data", "elliott_state.meta.json")
_TBL: dict = {}
_TF = "1d"
_K = K
_LAT: list = [0.0, None, None]


def _one_state(job):
    tk, d, h, l, c = job
    import elliott_v2 as V
    fb = max(0, len(c) - 80)
    recs = V.run_auto(h, l, c, from_bar=fb, tf=_TF) if _K == 0 else V.run_v2(h, l, c, k=_K, from_bar=fb, T=_TBL, tf=_TF)[0]
    r = recs[-1]
    if r is None or "w" not in r:
        return None
    k = len(c) - 1
    same = lambda q: q is not None and "w" in q and q["d"] == r["d"] and q["w"] == r["w"] and q.get("k") == r.get("k")
    while k - 1 >= fb and same(recs[k - 1]):
        k -= 1
    return (tk, d[-1], r["d"], r["w"], r["nx"], int(r.get("ok", 0)), r.get("p"), int(r.get("guess", 0)), r["inv"], d[k], len(c) - 1 - k,
            r.get("m", "imp"), int(r.get("dg", 0)), float(r.get("k", _K)), r.get("rv"), r.get("pr"), int(r.get("hg", 0)))


def store(workers: int = 6) -> None:
    """data/elliott_state.parquet: tf, ticker, bar, d, w, nx, ok, p, guess, inv, since (first bar of this wave), age (bars)."""
    global _TBL, _TF, _K
    import multiprocessing as mp
    import sys
    import pandas as pd
    sys.path.insert(0, HERE)
    from ai_journal.spike_zones import _load
    t0 = time.time()
    rows, meta = [], {}
    for tf in ("1d", "1w"):
        G = _load(tf, None, LOOK).sort_values(["ticker", "date"]).reset_index(drop=True)
        G = G[G.high.notna() & G.low.notna() & G.close.notna()]
        G["date"] = G["date"].astype(str).str[:10]
        meta["last_bar" if tf == "1d" else "last_bar_1w"] = str(G.date.max())
        jobs = []
        for tk, idx in G.groupby("ticker", sort=False).indices.items():
            if len(idx) >= 30:
                g = G.iloc[idx]
                jobs.append((tk, g.date.tolist(), g.high.to_numpy(float), g.low.to_numpy(float), g.close.to_numpy(float)))
        _TF = tf
        import elliott_v2 as V
        for kk in (2.0, 3.0, 0.0):                         # 0 = AUTO
            _K, _TBL = kk, (V.table_v2(kk) if kk else None)
            with mp.get_context("fork").Pool(workers) as pool:
                res = pool.map(_one_state, jobs, chunksize=20)
            got = [(int(kk), tf, *r) for r in res if r]
            rows += got
            meta[f"tickers_{tf}_k{int(kk)}"] = len(got)
            print(f"{tf} k{kk:g}: {len(jobs):,} tickers → {len(got):,} counts ({time.time() - t0:.0f}s)", flush=True)
        del G
    df = pd.DataFrame(rows, columns=["k", "tf", "ticker", "bar", "d", "w", "nx", "ok", "p", "guess", "inv", "since", "age", "m", "dg", "ka",
                                     "rv", "pr", "hg"])
    df["pr"] = df["pr"].astype("Int16")
    df["p"] = df["p"].astype("Int16")
    df.to_parquet(STORE + ".tmp", index=False)
    os.replace(STORE + ".tmp", STORE)
    meta.update({"built": time.strftime("%Y-%m-%d %H:%M"), "rows": len(df), "secs": round(time.time() - t0), "engine": "v2"})
    with open(META + ".tmp", "w") as f:
        json.dump(meta, f)
    os.replace(META + ".tmp", META)
    print(f"elliott store written {len(df):,} rows, {time.time() - t0:.0f}s", flush=True)


def latest_map(ttl: int = 1800):
    if _LAT[1] is not None and time.time() - _LAT[0] < ttl:
        return _LAT[1], _LAT[2]
    m, meta = {}, {}
    try:
        if os.path.exists(STORE):
            import duckdb
            with duckdb.connect() as con:                  # own connection, never the shared default
                df = con.execute(f"SELECT * FROM '{STORE}'").df()
            for r in df.itertuples(index=False):
                e = {"bar": r.bar, "d": r.d, "w": r.w, "nx": r.nx, "ok": int(r.ok), "inv": float(r.inv), "since": r.since,
                     "age": int(r.age)}
                if r.p is not None and str(r.p) not in ("<NA>", "nan"):
                    e["p"] = int(r.p)
                if int(r.guess):
                    e["guess"] = 1
                if getattr(r, "m", "imp") == "corr":
                    e["m"] = "corr"
                if int(getattr(r, "dg", 0) or 0):
                    e["dg"] = 1
                if int(getattr(r, "hg", 0) or 0):
                    e["hg"] = 1                              # ⌛ the running leg is more likely already over (2026-12-12)
                for f_ in ("rv", "pr"):
                    v_ = getattr(r, f_, None)
                    if v_ is not None and str(v_) not in ("nan", "<NA>"):
                        e[f_] = float(v_) if f_ == "rv" else int(v_)
                ka = getattr(r, "ka", None)
                if ka is not None and str(ka) not in ("nan", "<NA>"):
                    e["k"] = float(ka)
                m[(int(getattr(r, "k", 2)), r.tf, str(r.ticker).upper())] = e
            with open(META) as f:
                meta = json.load(f)
    except Exception:
        m, meta = {}, {}
    _LAT[0], _LAT[1], _LAT[2] = time.time(), m, meta
    return m, meta


def attach_latest(results: list) -> list:
    """Ultra rows: r["ew"] = {"1d": …, "1w": …} — the 1D state only when the row's scan date is the store's bar of that ticker,
    the 1W state when its weekly bar (dated by its week start) is at most 14 days before the scan date (never a later bar, no back-filled history)."""
    from datetime import date as _date
    m, meta = latest_map()
    if not m:
        return results
    last = meta.get("last_bar", "")
    for r in results:
        tk = (r.get("ticker") or "").upper()
        sd = str(r.get("scan_date") or r.get("vol15_date") or "")[:10] or last
        for kk, field in ((2, "ew"), (3, "ew3"), (0, "ewa")):
            out = {}
            e = m.get((kk, "1d", tk))
            if e and sd == e["bar"]:
                out["1d"] = e
            w = m.get((kk, "1w", tk))
            if w and sd:
                try:
                    gap = (_date.fromisoformat(sd) - _date.fromisoformat(str(w["bar"])[:10])).days
                except ValueError:
                    gap = -1
                if 0 <= gap <= 14:                     # the Studio 1W bar is dated by its week start (Sunday)
                    out["1w"] = w
            if out:
                r[field] = out
    return results


if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == "build":
        for kk in ([float(sys.argv[3])] if len(sys.argv) > 3 else KS):
            build(int(sys.argv[2]) if len(sys.argv) > 2 else 6, k=kk)
    elif len(sys.argv) > 1 and sys.argv[1] == "store":
        store(int(sys.argv[2]) if len(sys.argv) > 2 else 6)
