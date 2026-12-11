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
  △↺ rv    tri_reverse — after a △ breaks one way its OPPOSITE line is extended (same line, same penetration test) for
            min(triangle length, 60) bars; the first close beyond it is a break the other way (user 2026-12-11, LNT 1D: the
            wedge 06-01 → 09-14 broke down, the extended upper line was closed above on 10-06 — "es trendlaini ratom mtavrdeba").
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
GLYPH = {"box": "▭", "tri": "△", "rv": "△↺", "tl": "╲"}
RV_MAX = 60                      # △↺: the opposite line is watched for min(triangle length, RV_MAX) bars after the break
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


def box_causal(h, l, c, atr, cfg=BOX_CFG, base_fn=None):
    """▭ = ai_journal.bases.track_causal (the Bases-tab detector at every bar, tracked causally — see its docstring).
    Returns (bases, exits). base_fn: the nightly store's memo of bases._base_at (None = compute every bar)."""
    from .bases import track_causal, _pivots
    pl, ph = _pivots(l, cfg["k"], False), _pivots(h, cfg["k"], True)
    return track_causal(h, l, c, atr, pl, ph, cfg, cool=BOX_COOL, base_fn=base_fn)


def tri_causal(h, l, c, atr, k=TRI_K, min_len=TRI_MIN_LEN, max_len=TRI_MAX_LEN, last_j=TRI_LAST_J, min_touch=None):
    """△ = ai_journal.triangles.track_causal (the Triangles-tab rules searched causally — see its docstring)."""
    from .triangles import track_causal
    return track_causal(h, l, c, atr, k=k, min_len=min_len, max_len=max_len, last_j=last_j, min_touch=min_touch)


def tri_reverse(ps, c, max_bars=RV_MAX):
    """△↺ — ps from tri_causal (oldest first) → (events [{"i", "dir", "kind": "rv"}], ext aligned with ps: None or
    {"side": "upper" | "lower", "e": break bar, "to": hit bar or the last watched bar, "hit": bool}).
    A △ that broke DOWN watches its upper line, one that broke UP its lower line, from the bar after the break for
    min(length, max_bars) bars; the line and the penetration (pen) are the triangle's own, fixed on the break bar — causal."""
    ev, ext = [], []
    n = len(c)
    for p in ps:
        end = p.get("end")
        if not end or end[1] not in ("up", "down"):
            ext.append(None)
            continue
        e, dr = end
        dn = dr == "down"
        y0, s0, i0 = (p["yu"], p["su"], p["iu"]) if dn else (p["yl"], p["sl"], p["il"])
        last = min(e + max(min(e - p["s"], max_bars), 1), n - 1)
        hit = None
        for j in range(e + 1, last + 1):
            v = y0 + s0 * (j - i0)
            if v <= 0:
                last = j - 1
                break
            if (c[j] > v * (1 + p["pen"])) if dn else (c[j] < v * (1 - p["pen"])):
                hit = j
                break
        if last <= e:
            ext.append(None)
            continue
        ext.append({"side": "upper" if dn else "lower", "e": e, "to": hit if hit is not None else last, "hit": hit is not None,
                    "y0": y0, "s0": s0, "i0": i0})
        if hit is not None:
            ev.append({"i": hit, "dir": "up" if dn else "down", "kind": "rv"})
    ev.sort(key=lambda x: x["i"])
    return ev, ext


# ▭ CHAIN (2026-12-07, user on GIS 1W 2010-13: "ai eseti gadadebuli zonebis mozebna rom Segvezlos damatebit kargi iqneboda") —
# consecutive ▭ boxes that overlap each other, stepping up (↗), sideways (→) or down (↘). Calibrated on that GIS example (weekly
# boxes 34.3-37.5 → 34.9-38.4 → 36.8-40.5 → 37.6-40.8, up exit 2013-01-25: a 4-step ↗ chain) and on 400 liquid names 2021-26:
#   link     the next tracked box overlaps the previous one by ≥ ⅓ of the smaller box's height and starts ≤ 20 bars after the
#            previous one ended (in practice they overlap in time — the detector's boxes reach back);
#   step     a linked box counts as a new step unless it is the previous box seen again (price IoU ≥ 0.8: the re-detection after a
#            failed exit), which keeps the chain without adding to it;
#   trend    (mid of the newest box − mid of the first) / mean box height: ≥ +0.5 ↗ · ≤ −0.5 ↘ · else →.
# Causal: a box's link is decided with the box as known at that bar — as first seen (rep0) on the bar it appears, as finally
# drawn on its exit bar, as of the last bar while it is still current; the earlier boxes are closed by then. Nothing is revised.
# Sample rates (400 liquid, 1D): a chain ≥ 3 is current in ~25 % of names (↗ ~4 %), up exits from a ≥ 3 chain ~0.9 / name-year;
# 1W: ~13 % (↗ ~4 %), ~0.08 / name-year. A READING / search layer: not tested on returns (▭ breakouts alone: SHELF_BREAK_V1 0/3).
CHAIN_OV, CHAIN_SAME, CHAIN_GAP, CHAIN_MIN, CHAIN_TREND = 0.33, 0.8, 20, 3, 0.5


def _chain_link(r, pr):
    lo, hi = max(r["floor"], pr["floor"]), min(r["ceil"], pr["ceil"])
    ovf = (hi - lo) / max(min(r["ceil"] - r["floor"], pr["ceil"] - pr["floor"]), 1e-12)
    iou = max(hi - lo, 0.0) / max(max(r["ceil"], pr["ceil"]) - min(r["floor"], pr["floor"]), 1e-12)
    return ovf >= CHAIN_OV, iou >= CHAIN_SAME


def box_chains(bases):
    """bases from box_causal (oldest first) → (events, state).
    events: {"i", "ev": "join" (a new step makes the chain ≥ 3, on the bar the box first appears) | "exit" (the box of a ≥ 3 chain
    is left, on the exit bar), "dir": up/down/None, "n": steps, "trend": up/flat/down, "net"}.
    state: the current box (price still inside) with its chain — {"n", "trend", "net", "floor", "ceil", "i0"} — or None."""
    nf, sf = [], []                                         # final step count / chain start of every box (its final rep)

    def at(i, rep):
        if i == 0:
            return 1, 0, False
        p = bases[i - 1]
        pend = p["exit"][0] if p["exit"] else p["last"]
        lk, same = _chain_link(rep, p["rep"])
        if not lk or rep["s"] - pend > CHAIN_GAP:
            return 1, i, False
        return nf[i - 1] + (0 if same else 1), sf[i - 1], same

    def trend(s, i, rep):
        reps = [bases[j]["rep"] for j in range(s, i)] + [rep]
        net = ((reps[-1]["floor"] + reps[-1]["ceil"]) - (reps[0]["floor"] + reps[0]["ceil"])) / 2 / \
            max(float(np.mean([r["ceil"] - r["floor"] for r in reps])), 1e-12)
        return ("up" if net >= CHAIN_TREND else "down" if net <= -CHAIN_TREND else "flat"), round(float(net), 2)

    events = []
    for i, b in enumerate(bases):
        r0 = b.get("rep0", b["rep"])
        n0, s0, same0 = at(i, r0)
        if n0 >= CHAIN_MIN and not same0:
            tr = trend(s0, i, r0)
            events.append({"i": b["first"], "ev": "join", "dir": None, "n": n0, "trend": tr[0], "net": tr[1]})
        n1, s1, _ = at(i, b["rep"])
        nf.append(n1); sf.append(s1)
        if b["exit"] and n1 >= CHAIN_MIN:
            tr = trend(s1, i, b["rep"])
            events.append({"i": b["exit"][0], "ev": "exit", "dir": b["exit"][1], "n": n1, "trend": tr[0], "net": tr[1]})
    state = None
    if bases and bases[-1]["exit"] is None and nf[-1] >= 2:
        b = bases[-1]; tr = trend(sf[-1], len(bases) - 1, b["rep"])
        state = {"n": nf[-1], "trend": tr[0], "net": tr[1], "floor": round(float(b["rep"]["floor"]), 4),
                 "ceil": round(float(b["rep"]["ceil"]), 4), "i0": b["first"]}
    events.sort(key=lambda e: e["i"])
    return events, state


def _marks(events, n_window=WINDOW):
    """one mark per (bar, direction) that has a break: all same-direction kinds in the last n_window bars."""
    out = []
    for dr in ("up", "down"):
        ev = sorted((e for e in events if e["dir"] == dr), key=lambda e: e["i"])
        for t in sorted({e["i"] for e in ev}):
            win = [e for e in ev if t - n_window <= e["i"] <= t]
            kinds = [k for k in ("box", "tri", "rv", "tl") if any(e["kind"] == k for e in win)]
            now = [k for k in kinds if any(e["kind"] == k and e["i"] == t for e in win)]
            out.append({"date": next(e["date"] for e in ev if e["i"] == t), "dir": dr, "kinds": kinds, "new": now,
                        "n": len(kinds), "text": "".join(GLYPH[k] for k in kinds) + (f" {len(kinds)}" if len(kinds) > 1 else ""),
                        "structure": any(k in ("box", "tri", "rv") for k in kinds)})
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
    from .bases import for_ticker_hindsight as bases_for          # algo=1: the old tab version (hindsight), for audits only
    from .triangles import for_ticker_hindsight as tri_for, TF_CFG as TRI_CFG

    g = _load(tf, None, lookback, ticker.upper()).reset_index(drop=True)
    if len(g) < 3 * TL_LEN:
        return {"ticker": ticker.upper(), "tf": tf, "bars": int(len(g)), "boxes": [], "triangles": [], "tl": [], "marks": [],
                "chains": [], "chain_state": None}
    d = [str(x)[:10] for x in g["date"]]
    pos = {x: i for i, x in enumerate(d)}
    h, l, c = (g[k].to_numpy(float) for k in ("high", "low", "close"))
    events = []

    boxes, tris, chains, chain_state = [], [], [], None
    if algo == 2:
        atr = g["atr_14"].to_numpy(float)
        bs, bx = box_causal(h, l, c, atr)
        ch_ev, ch_st = box_chains(bs)
        chains = [{"date": d[e["i"]], **{k: e[k] for k in ("ev", "dir", "n", "trend", "net")}} for e in ch_ev]
        if ch_st:
            chain_state = {**{k: v for k, v in ch_st.items() if k != "i0"}, "since": d[ch_st["i0"]], "bar": d[-1]}
        for b in bs:
            r = b["rep"]; ex = b["exit"]
            boxes.append({"start": d[r["s"]], "end": d[ex[0]] if ex else d[b["last"]], "floor": round(r["floor"], 4),
                          "ceil": round(r["ceil"], 4), "status": ex[1] if ex else "inside", "break_date": d[ex[0]] if ex else None,
                          "seen_from": d[b["first"]], "height_pct": round((r["ceil"] / r["floor"] - 1) * 100, 1)})
        events += [{**e, "date": d[e["i"]]} for e in bx]
        ps, tb = tri_causal(h, l, c, atr, min_touch=TRI_TOUCH)
        rv_ev, rv_ext = tri_reverse(ps, c)
        for p, x in zip(ps, rv_ext):
            e = p["end"][0] if p.get("end") else len(c) - 1
            st = p["end"][1] if p.get("end") else "forming"
            lu = lambda x: p["yu"] + p["su"] * (x - p["iu"]); ld = lambda x: p["yl"] + p["sl"] * (x - p["il"])
            tris.append({"status": st, "start": d[p["s"]], "last_touch": d[p["a"]], "seen_from": d[p["t0"]],
                         "break_date": d[e] if st in ("up", "down") else None, "touches": [p["tu"], p["tl"]],
                         "lines": [{"side": "upper", "points": [{"time": d[p["s"]], "value": round(lu(p["s"]), 4)}, {"time": d[e], "value": round(lu(e), 4)}]},
                                   {"side": "lower", "points": [{"time": d[p["s"]], "value": round(ld(p["s"]), 4)}, {"time": d[e], "value": round(ld(e), 4)}]}]})
            if x:                                                  # △↺ the watched opposite line (dashed), to the hit or the watch end
                fx = lambda z: x["y0"] + x["s0"] * (z - x["i0"])
                tris[-1]["lines"].append({"side": x["side"], "ext": True, "hit": x["hit"],
                                          "points": [{"time": d[x["e"]], "value": round(fx(x["e"]), 4)}, {"time": d[x["to"]], "value": round(fx(x["to"]), 4)}]})
                tris[-1]["reverse_date"] = d[x["to"]] if x["hit"] else None
        events += [{**e, "date": d[e["i"]]} for e in tb]
        events += [{**e, "date": d[e["i"]]} for e in rv_ev]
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
           "boxes": boxes, "triangles": tris, "tl": segs, "marks": _marks(events, window), "chains": chains, "chain_state": chain_state,
           "events": [{k: e[k] for k in ("date", "dir", "kind")} for e in sorted(events, key=lambda e: e["i"])],
           "params": {"tl_len": TL_LEN, "tl_mult": TL_MULT, "window": window, "algo": algo}}
    _CACHE[key] = (time.time(), out)
    return out
