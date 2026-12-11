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
"""
from __future__ import annotations

import json
import os
import time

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
TABLE = os.path.join(ROOT, "data", "elliott_table.json")
K = 2.0                    # reversal size in ATR14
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


def _table() -> dict:
    try:
        with open(TABLE) as f:
            return json.load(f)
    except Exception:
        return {}


def describe(st: dict, T: dict) -> dict:
    """Compact per-bar record: d (↑/↓), w (wave), nx (swing name), ok (decided), p (% from the table), np (table n), inv, fib."""
    s, n = st["s"], st["n"]
    out = {"d": "↑" if s == 1 else "↓", "w": WAVE[n], "inv": round(st["inv"], 4) if st["inv"] is not None else None,
           "fib": [[lab, round(v, 4)] for lab, v in st["fib"]]}
    if st["dec"]:
        out["nx"] = _name(st["tx_high"], st["dec"] == 1, s); out["ok"] = 1
        return out
    cell = (T.get("cells") or {}).get(f"{s}:{n}")
    rule = RULE[n]
    if cell and cell.get("n", 0) >= 200:
        ph = cell["p_higher"]
        higher = (rule == 1) if rule else (ph >= 0.5)
        out["p"] = round(100 * (ph if higher else 1 - ph)); out["np"] = cell["n"]
    else:
        higher = (rule == 1) if rule else True
    out["nx"] = _name(st["tx_high"], higher, s)
    if not rule:
        out["guess"] = 1                                  # no Elliott rule for this leg (1, A) — the more frequent outcome
    return out


def run(h: np.ndarray, l: np.ndarray, c: np.ndarray, from_bar: int = 0, T: dict | None = None):
    """Per-bar records for bars >= from_bar, plus the zigzag pivots and the last bar's full state (for the chart)."""
    T = _table() if T is None else T
    piv, dirn, ei, ep, npv = zigzag(h, l, c)
    recs = [None] * len(c)
    last = None
    for t in range(from_bar, len(c)):
        st = state_at(piv, int(npv[t]), int(dirn[t]), int(ei[t]), float(ep[t]))
        if st is not None:
            recs[t] = describe(st, T)
        if t == len(c) - 1:
            last = st
    return recs, piv, last


# ── /api/bar_signals tf=1d ────────────────────────────────────────────────────────────────────────────────────────────────
def _history(ticker: str):
    try:
        import sys
        sys.path.insert(0, HERE)
        from ai_journal.spike_zones import _load
        df = _load("1d", None, LOOK, ticker.upper())
        if df is None or df.empty:
            return None
        df = df.sort_values("date")
        return ([str(d)[:10] for d in df.date], df.high.to_numpy(float), df.low.to_numpy(float), df.close.to_numpy(float))
    except Exception:
        return None


def _series(result: list, ticker: str):
    """The Superchart bars, warmed up with the stored history before the first shown bar (same count for any depth)."""
    d = [str(b.get("date"))[:10] for b in result]
    h = [float(b.get("high")) for b in result]; lo = [float(b.get("low")) for b in result]; c = [float(b.get("close")) for b in result]
    H = _history(ticker) if ticker else None
    if H is not None:
        hd, hh, hl, hc = H
        k = int(np.searchsorted(np.array(hd), d[0]))     # stored bars strictly before the first shown bar
        same_basis = k < len(hd) and hd[k] == d[0] and abs(hc[k] / c[0] - 1) < 0.02
        if k > 0 and same_basis:
            return hd[:k] + d, np.r_[hh[:k], h], np.r_[hl[:k], lo], np.r_[hc[:k], c], k
    return d, np.array(h), np.array(lo), np.array(c), 0


def attach_bars(result: list, ticker: str = "") -> None:
    """b["ew"] on every bar with a count (known at the bar's close)."""
    if not result or len(result) < 30:
        return
    try:
        _, h, l, c, k = _series(result, ticker)
    except (TypeError, ValueError):
        return
    if np.isnan(h).any() or np.isnan(l).any():
        return
    recs, _, _ = run(h, l, c, from_bar=k)
    for i, b in enumerate(result):
        r = recs[k + i]
        if r is not None:
            b["ew"] = r


def _with_live(ticker: str, d: list, h, l, c):
    """Append the Massive bars newer than the stored history (today's forming bar), as the Superchart row sees them; only when
    the overlap bar agrees (same price basis)."""
    try:
        import sys
        sys.path.insert(0, HERE)
        from data import fetch_ohlcv
        df = fetch_ohlcv(ticker.upper(), interval="1d", bars=10)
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


def chart(ticker: str, limit: int = 700) -> dict:
    """Today's count for the chart overlay: zigzag pivots (HH/HL/LH/LL), wave numbers of the current count, Fibonacci zones,
    invalidation line and the likely next swing at the last bar. Pivots sit on their pivot bars (today's view, not history)."""
    H = _history(ticker)
    if H is None:
        return {"ticker": ticker.upper(), "pivots": [], "error": "no bars"}
    d, h, l, c = H
    d, h, l, c = _with_live(ticker, d, h, l, c)
    T = _table()
    piv, dirn, ei, ep, npv = zigzag(h, l, c)
    t = len(c) - 1
    st = state_at(piv, int(npv[t]), int(dirn[t]), int(ei[t]), float(ep[t]))
    first = d[max(0, len(d) - limit)]
    pivots = []
    last_kind = {1: None, -1: None}
    for (pi, ci, pr, kd) in piv:
        prev = last_kind[kd]
        name = None if prev is None else (("HH" if pr > prev else "LH") if kd == 1 else ("HL" if pr > prev else "LL"))
        last_kind[kd] = pr
        if d[pi] >= first:
            pivots.append({"date": d[pi], "price": round(pr, 4), "kind": kd, "hl": name, "known": d[ci]})
    out = {"ticker": ticker.upper(), "last": d[t], "k_atr": K, "pivots": pivots, "count": None}
    if st is not None:
        rec = describe(st, T)
        waves = []
        for j, (bi, pr, kd) in enumerate(st["pts"]):
            waves.append({"date": d[bi], "price": round(pr, 4), "label": "0" if j == 0 else WAVE[j], "tentative": j == len(st["pts"]) - 1})
        out["count"] = {**rec, "waves": waves, "ext_date": d[int(ei[t])], "ext": round(float(ep[t]), 4)}
    return out


# ── 20-year table ─────────────────────────────────────────────────────────────────────────────────────────────────────────
def _scan_ticker(args):
    """Counts (s, n, era, higher) over the undecided bars of one series whose leg end is known."""
    h, l, c, keep, era = args
    piv, dirn, ei, ep, npv = zigzag(h, l, c)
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


def build(workers: int = 6) -> None:
    """Fit P(the leg ends beyond its reference) per (direction, wave) on the analytics lake, 2004-2021 (also 2022-26 shown)."""
    import multiprocessing as mp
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
    jobs = [(h[s:e], l[s:e], c[s:e], keep[s:e], era[s:e]) for s, e in zip(starts, ends) if keep[s:e].any() and e - s >= 60]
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
    fit_bars = sum(v for (s_, n_, e_, hi), v in tot.items() if e_ < 2)
    out = {"built": time.strftime("%Y-%m-%d %H:%M"), "k_atr": K, "fit": "2004-01-02..2021-12-31, lake close >= 3, $vol >= 1M, "
           "undecided bars", "bars": int(fit_bars), "cells": cells}
    with open(TABLE + ".tmp", "w") as f:
        json.dump(out, f, indent=1, ensure_ascii=False)
    os.replace(TABLE + ".tmp", TABLE)
    print(json.dumps(out, indent=1, ensure_ascii=False))
    print(f"done {time.time() - t0:.0f}s", flush=True)


if __name__ == "__main__":
    import sys
    if len(sys.argv) > 1 and sys.argv[1] == "build":
        build(int(sys.argv[2]) if len(sys.argv) > 2 else 6)
