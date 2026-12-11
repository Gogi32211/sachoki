"""🧩 BREAK_HOLD — the Struct row's "fake chance" chips (DISPLAY ONLY). User 2026-12-11: "🧩 Struct რიგში".

A break is either a ▭ box exit (the app's own ▭ mark, structure.box_causal) or a swing-level break: the close crosses the
last 3-3 pivot high (a new HH in the making) or pivot low (a new LL). The pivot at p is known on bar p + 3, and each level
breaks once. This is the PIVOT_LTF_V1 detector, ported 1:1.
fake = a close back across the level within 5 sessions. For a box that means back inside [floor, ceil]; for a swing, back across P.
The chip is the calibrated P(fake), research_out/break_hold_v1/calib.py, fitted 2004-21 and checked out of sample on 2022-26:
  on the break bar t       kind × direction × distance-beyond-level quintile (close − level, in ATR) — daily bars only,
                           so every break in the history gets it
  on the next bar t + 1    … × next-morning first-hour tercile (15m, known at 10:30 of t + 1; Massive bars_from_1m 2022 →)
The break day's own 15m late push was in the first model but added ≈ 0 over distance out of sample (calib.py RUN 1), so
it is not used. OOS 2022-26: Brier skill vs the base rate +8-10 % (day) / +12-17 % (t + 1), decile reliability within
2-8 pp; down-breaks read ~3-5 pp high (their base rate fell 2022-26).
What the research says (FAKE_BREAK_LTF_V2, PIVOT_LTF_V2): whether a break holds 5 days is readable, but it never turned
into money (every money test NULL). A reading layer only — never a buy / sell rule, ranker or gate.
"""
from __future__ import annotations

import json
import logging
import os
import time

import numpy as np
import pandas as pd

log = logging.getLogger(__name__)
HERE = os.path.dirname(os.path.abspath(__file__))
MODEL_P = os.path.join(HERE, "data", "break_hold_model.json")
M15 = "/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m/15m"
K = 3                                   # 3-3 pivots (PIVOT_LTF_V1)
_MODEL: list = [None]
_CACHE: dict = {}
_TTL = 1800


def model() -> dict:
    if _MODEL[0] is None:
        with open(MODEL_P) as f:
            _MODEL[0] = json.load(f)
    return _MODEL[0]


def wilder_ewm(h, l, c, n=14):
    """research_out/fake_break_v1/features.wilder_atr (the ▭ exit study's ATR: ewm 1/n, min_periods n)."""
    pc = np.r_[np.nan, c[:-1]]
    tr = np.nanmax(np.c_[h - l, np.abs(h - pc), np.abs(l - pc)], axis=1)
    return pd.Series(tr).ewm(alpha=1 / n, adjust=False, min_periods=n).mean().to_numpy()


def wilder(h, l, c, n=14):
    """Wilder ATR as in research_out/fib_sr_v1/features.wilder (SMA seed of TR[1..n] on bar n, then RMA) — one series."""
    atr = np.full(len(c), np.nan)
    if len(c) < n + 1:
        return atr
    tr = np.r_[np.nan, np.maximum.reduce([h[1:] - l[1:], np.abs(h[1:] - c[:-1]), np.abs(l[1:] - c[:-1])])]
    atr[n] = tr[1:n + 1].mean()
    for t in range(n + 1, len(c)):
        atr[t] = (atr[t - 1] * (n - 1) + tr[t]) / n
    return atr


def swing_breaks(h, l, c):
    """research_out/pivot_ltf_v1/events.breaks for one series → [(t, up, P)]."""
    out = []
    ph = pl = -1
    ph_used = pl_used = True
    for t in range(2 * K + 1, len(c)):
        p = t - 1 - K                                            # pivot confirmed on bar t − 1
        if h[p] == h[p - K:p + K + 1].max():
            ph, ph_used = p, False
        if l[p] == l[p - K:p + K + 1].min():
            pl, pl_used = p, False
        if not ph_used and ph >= 0 and c[t] > h[ph] and c[t - 1] <= h[ph]:
            out.append((t, True, float(h[ph]))); ph_used = True
        if not pl_used and pl >= 0 and c[t] < l[pl] and c[t - 1] >= l[pl]:
            out.append((t, False, float(l[pl]))); pl_used = True
    return out


def morning(close_t, up, A, t, nx):
    """research_out/fake_break_ltf_v2/features.feats → NEXT_first_hour (+ the basis / bin guards of calib.py).
    t / nx: the break day's / the next day's 15m bins in time order, raw prices (scaled to the daily basis by close_t)."""
    if t is None or nx is None or len(t) < 20 or len(nx) < 4:
        return None
    f = close_t / t.close.iat[-1]
    if not (np.isfinite(f) and abs(np.log(f)) < 0.02):
        return None
    s = 1.0 if up else -1.0
    return float(s * (nx.close.iat[3] - nx.open.iat[0]) * f / A)


def _bars15(sym: str):
    fp = os.path.join(M15, f"{sym}.parquet")
    if not os.path.exists(fp):
        return {}
    S = pd.read_parquet(fp, columns=["day", "b", "open", "high", "low", "close", "volume"])
    S["day"] = S.day.astype(str).str[:10]
    S = S.sort_values(["day", "b"], kind="stable")
    return {d: g.reset_index(drop=True) for d, g in S.groupby("day", sort=False)}


def _probs(g: dict, dist: float, nfh):
    dq = int(np.digitize(dist, g["dist_cuts"]))
    p_day = g["p_dist"][str(dq)]
    if nfh is None or not np.isfinite(nfh):
        return p_day, None
    mt = int(np.digitize(nfh, g["morning_cuts"]))
    return p_day, g["p_dist_morning"].get(f"{dq}{mt}", p_day)


def events_for(d, h, l, c, by15):
    """→ list of chips: {date, k (sw|box), dir, lvl, p (0-100), st (day|am), from (break date, am only)}.
    Swing ATR = fib_sr Wilder (PIVOT_LTF_V1); ▭ boxes and their ATR = the FAKE_BREAK_V1 path (box_causal on wilder_ewm)."""
    from ai_journal.structure import box_causal
    M = model()
    Asw = wilder(h, l, c); Abx = wilder_ewm(h, l, c)
    ev = [(t, up, P, "sw", Asw[t]) for t, up, P in swing_breaks(h, l, c)]
    bs, bx = box_causal(h, l, c, Abx)
    lv = {b["exit"][0]: (float(b["rep"]["floor"]), float(b["rep"]["ceil"])) for b in bs if b["exit"]}
    for e in bx:                                                 # only exits that carry a ▭ mark (cool-down respected)
        if e["i"] in lv:
            fl, ce = lv[e["i"]]
            ev.append((e["i"], e["dir"] == "up", ce if e["dir"] == "up" else fl, "box", Abx[e["i"]]))
    out = []
    n = len(c)
    for t, up, L, kind, a in ev:
        if not (np.isfinite(a) and a > 0):
            continue
        g = M["groups"][f"{kind}_{'up' if up else 'down'}"]
        dist = (1.0 if up else -1.0) * (c[t] - L) / a
        nfh = morning(c[t], up, a, by15.get(d[t]), by15.get(d[t + 1])) if (by15 and t + 1 < n) else None
        p_day, p_am = _probs(g, dist, nfh)
        dr = "up" if up else "down"
        base = int(round(g["base"] * 100))
        out.append({"date": d[t], "k": kind, "dir": dr, "lvl": round(L, 4), "p": int(round(p_day * 100)), "st": "day",
                    "dist": round(float(dist), 2), "base": base})
        if p_am is not None:
            out.append({"date": d[t + 1], "k": kind, "dir": dr, "lvl": round(L, 4), "p": int(round(p_am * 100)), "st": "am",
                        "from": d[t], "dist": round(float(dist), 2), "base": base, "p_day": int(round(p_day * 100))})
    return out


def for_ticker(ticker: str, lookback: int = 2500) -> dict:
    """{date: [chip, …]} for one ticker (cached 30 min). Day chips need only daily bars; t + 1 chips need the 15m store."""
    tk = ticker.upper()
    hit = _CACHE.get(tk)
    if hit and time.time() - hit[0] < _TTL:
        return hit[1]
    out: dict = {}
    try:
        from ai_journal.spike_zones import _load
        g = _load("1d", None, lookback, tk).reset_index(drop=True)
        if len(g) >= 60:
            by15 = _bars15(tk)
            d = [str(x)[:10] for x in g["date"]]
            h, l, c = (g[k].to_numpy(float) for k in ("high", "low", "close"))
            for ch in events_for(d, h, l, c, by15):
                out.setdefault(ch["date"], []).append(ch)
    except Exception as e:                                       # a display layer never breaks the page
        log.warning("break_hold %s: %s", tk, e)
    _CACHE[tk] = (time.time(), out)
    return out
