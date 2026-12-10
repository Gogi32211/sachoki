"""
ai_journal/bases.py — 📦 long accumulation bases (user, 2026-11-09, AMD 1D 2026: "tavidan iyo ufro didi reinji ... mere
daviwrovda. an sul viwro iyo da shuashi moxda axtoma da mere daubrunda pirvandel reings ... kargi iqneboda rom Semezlos mogroveba").

A WATCHLIST / reading layer, not a buy signal. What 20 years say about bases: chasing the break of a box was NULL
(SHELF_BREAK_V1 0/3, WIDE_BOX_VOL, TRIANGLE break +0.10 matched, TR SOS −0.30); what holds is buying weakness at a floor
tested many times (🧊 Coil-Floor +0.75, Zone-Retest). So every row says WHERE in the base the price is now.

Definition (bars ≤ as_of only; a pivot needs its k right-hand bars before it exists):
  outer base  the LONGEST window [s, t] (L = min_len..max_len bars, step 5) such that
              core = closes between their 10th and 90th percentile; floor = 5th pct of the core bars' lows,
              ceiling = 95th pct of their highs (a short spike outside does not move the box);
              ≥ 88 % of closes within floor − ½ATR .. ceiling + ½ATR; height 6..45 % (1D; 1W 10..70 %) and 2.5..12 ATR;
              drift of a straight-line fit of the closes over the window ≤ 50 % of the height (a slow trend is not a base);
              ≥ 2 pivot lows within the floor band and ≥ 2 pivot highs within the ceiling band (band = max(½ATR, 2 %), ≥ 5 bars apart);
              the close at t inside floor − ½ATR .. ceiling + ½ATR.
  type A      NARROWING: the last m bars (m = inner_min..inner_max, the longest that fits) span ≤ 50 % of the base height.
  type B      EXCURSION + RETURN: inside the base a run of ≤ 15 closes beyond the ceiling (floor) by > ½ATR that reached
              ≥ 2 ATR past it, then closed back inside.
  status      scan: 'inside' (base alive at the last bar) or 'up' / 'down' = a base alive `recent` bars ago whose first
              close beyond ceiling + ½ATR / floor − ½ATR came after it.
"""
from __future__ import annotations

import logging
import time

import numpy as np
import pandas as pd

from .spike_zones import _dv_m, _load

log = logging.getLogger(__name__)

TF_CFG = {
    "1d": dict(k=3, min_len=40, max_len=300, step=5, lookback=420, inner_min=15, inner_max=60, recent=5, run=20,
               min_h=0.06, max_h=0.45, hist=[1000, 2500], hist_step=3),
    "1w": dict(k=2, min_len=15, max_len=156, step=3, lookback=260, inner_min=6, inner_max=26, recent=2, run=8,
               min_h=0.10, max_h=0.70, hist=[500, 1500], hist_step=1),
}
INSIDE, DRIFT, MIN_ATR_H, MAX_ATR_H = 0.88, 0.50, 2.5, 12.0
INNER_MAX_RATIO, EXC_ATR, EXC_MAX_BARS = 0.50, 2.0, 15
_TTL = 600
_CACHE: dict = {}
_FT_CACHE: dict = {}     # for_ticker (chart history), separate from the scan cache


def _pivots(v: np.ndarray, k: int, is_high: bool) -> np.ndarray:
    """k-bar fractal pivots, as a boolean at the pivot bar; usable at bar t only when pivot index ≤ t − k."""
    n = len(v); out = np.zeros(n, bool)
    if n < 2 * k + 1:
        return out
    w = np.lib.stride_tricks.sliding_window_view(v, 2 * k + 1)
    mid = w[:, k]
    out[k:n - k] = (mid >= w.max(1)) if is_high else (mid <= w.min(1))
    return out


def _touches(idx: np.ndarray) -> int:
    n, last = 0, -99
    for i in idx:
        if i - last >= 5:
            n += 1; last = i
    return n


def _qrows(vals, sel, q):
    """numpy's default (linear) quantile q, bit for bit, of the values picked by `sel` in each row.
    vals = one window's values in ascending order; sel = rows × len(vals) booleans in that same order."""
    R, n = sel.shape
    cnt = sel.sum(1)
    cs = (np.cumsum(sel, axis=1) + (np.arange(R) * (n + 1))[:, None]).ravel()
    vi = (cnt - 1) * q                                        # numpy: (n - 1) * quantiles
    lo = np.floor(vi)
    gam = vi - lo
    lo = lo.astype(np.intp)
    top = vi >= cnt - 1                                       # one value only → that value
    base = np.arange(R) * (n + 1)
    j0 = np.searchsorted(cs, base + lo + 1) - np.arange(R) * n
    j1 = np.searchsorted(cs, base + np.minimum(lo + 1, cnt - 1) + 1) - np.arange(R) * n
    a, b = vals[np.clip(j0, 0, n - 1)], vals[np.clip(j1, 0, n - 1)]
    gam = np.where(top, 1.0, gam); b = np.where(top, a, b)
    d = b - a
    out = a + d * gam
    return np.where(gam >= 0.5, b - d * (1 - gam), out)       # numpy _lerp


def _base_at(h, l, c, atr, pl, ph, t: int, cfg: dict):
    """the longest base ending at bar t (inclusive), or None. Same answer as _base_at_ref bit for bit (2026-12-06): the
    quantiles / ATR median of every candidate length are taken at once from one sort of the window, and only the lengths that
    pass those checks go through the drift fit and the pivot touches, longest first. ~10× faster (Struct, Bases history)."""
    Ls = np.arange(cfg["max_len"], cfg["min_len"] - 1, -cfg["step"])
    Ls = Ls[Ls <= t + 1]
    if len(Ls) == 0:
        return None
    Lw = int(Ls[0]); s0 = t + 1 - Lw
    wc, wl, wh, wa = c[s0:t + 1], l[s0:t + 1], h[s0:t + 1], atr[s0:t + 1]
    if np.isnan(wc).any() or np.isnan(wl).any() or np.isnan(wh).any():
        return _base_at_ref(h, l, c, atr, pl, ph, t, cfg)
    valid = np.arange(Lw)[None, :] >= (Lw - Ls)[:, None]        # rows = lengths (longest first), cols = window position
    oc = np.argsort(wc, kind="stable"); vc = wc[oc]
    sc = valid[:, oc]
    q10, q90 = _qrows(vc, sc, 0.10), _qrows(vc, sc, 0.90)
    core = valid & (wc[None, :] >= q10[:, None]) & (wc[None, :] <= q90[:, None])
    ol = np.argsort(wl, kind="stable"); oh = np.argsort(wh, kind="stable")
    floor = _qrows(wl[ol], core[:, ol], 0.05); ceil = _qrows(wh[oh], core[:, oh], 0.95)
    with np.errstate(invalid="ignore", divide="ignore"):
        ok = (floor > 0) & (ceil > floor)
        hp = ceil / floor - 1
        ok &= (cfg["min_h"] <= hp) & (hp <= cfg["max_h"])
        an = ~np.isnan(wa)
        oa = np.argsort(wa, kind="stable"); va = wa[oa]
        sa = (valid & an[None, :])[:, oa]
        na = sa.sum(1)
        cs = (np.cumsum(sa, axis=1) + (np.arange(len(Ls)) * (Lw + 1))[:, None]).ravel()
        base = np.arange(len(Ls)) * (Lw + 1)
        mid = na // 2
        jm = np.searchsorted(cs, base + mid + 1) - np.arange(len(Ls)) * Lw
        jl = np.searchsorted(cs, base + np.maximum(mid, 1)) - np.arange(len(Ls)) * Lw
        hi_, lo_ = va[np.clip(jm, 0, Lw - 1)], va[np.clip(jl, 0, Lw - 1)]
        a = np.where(na == 0, np.nan, np.where(na % 2 == 1, hi_, (lo_ + hi_) / 2.0))   # numpy nanmedian
        ok &= a > 0
        rat = (ceil - floor) / a
        ok &= (MIN_ATR_H <= rat) & (rat <= MAX_ATR_H)
        tol = 0.5 * a
        ok &= (floor - tol <= c[t]) & (c[t] <= ceil + tol)
        inb = valid & (wc[None, :] >= (floor - tol)[:, None]) & (wc[None, :] <= (ceil + tol)[:, None])
        ins = inb.sum(1) / Ls
        ok &= ~(ins < INSIDE)
    k = cfg["k"]
    for r in np.flatnonzero(ok):                                 # longest first, exactly as the reference loop
        L = int(Ls[r]); s = t + 1 - L
        fl, ce, tl_ = float(floor[r]), float(ceil[r]), float(tol[r])
        cw = c[s:t + 1]
        x = np.arange(L, dtype=float); sl = np.polyfit(x, cw, 1)[0]
        if abs(sl * (L - 1)) > DRIFT * (ce - fl):
            continue
        band = max(tl_, 0.02 * fl)
        hi_end = t - k
        pli = np.flatnonzero(pl[s:hi_end + 1] & (l[s:hi_end + 1] <= fl + band)) if hi_end >= s else np.zeros(0, int)
        phi = np.flatnonzero(ph[s:hi_end + 1] & (h[s:hi_end + 1] >= ce - band)) if hi_end >= s else np.zeros(0, int)
        tf_, tc_ = _touches(pli), _touches(phi)
        if tf_ < 2 or tc_ < 2:
            continue
        return dict(s=s, t=t, floor=fl, ceil=ce, atr=float(a[r]), tol=tl_, inside=float(ins[r]), ft=tf_, ct=tc_,
                    drift=float(sl * (L - 1) / (ce - fl)))
    return None


def _base_at_ref(h, l, c, atr, pl, ph, t: int, cfg: dict):
    """the longest base ending at bar t (inclusive), or None — the reference loop (one length at a time)."""
    k = cfg["k"]
    for L in range(cfg["max_len"], cfg["min_len"] - 1, -cfg["step"]):
        s = t + 1 - L
        if s < 0:
            continue
        cw = c[s:t + 1]
        q10, q90 = np.quantile(cw, [0.10, 0.90])
        core = (cw >= q10) & (cw <= q90)
        floor = float(np.quantile(l[s:t + 1][core], 0.05)); ceil = float(np.quantile(h[s:t + 1][core], 0.95))
        if not (floor > 0 and ceil > floor):
            continue
        hp = ceil / floor - 1
        if not (cfg["min_h"] <= hp <= cfg["max_h"]):
            continue
        a = float(np.nanmedian(atr[s:t + 1]))
        if not (a > 0):
            continue
        if not (MIN_ATR_H <= (ceil - floor) / a <= MAX_ATR_H):
            continue
        tol = 0.5 * a
        if not (floor - tol <= c[t] <= ceil + tol):
            continue
        ins = float(((cw >= floor - tol) & (cw <= ceil + tol)).mean())
        if ins < INSIDE:
            continue
        x = np.arange(L, dtype=float); sl = np.polyfit(x, cw, 1)[0]
        if abs(sl * (L - 1)) > DRIFT * (ceil - floor):
            continue
        band = max(tol, 0.02 * floor)
        hi_end = t - k                                   # pivots confirmed by t
        pli = np.flatnonzero(pl[s:hi_end + 1] & (l[s:hi_end + 1] <= floor + band)) if hi_end >= s else np.zeros(0, int)
        phi = np.flatnonzero(ph[s:hi_end + 1] & (h[s:hi_end + 1] >= ceil - band)) if hi_end >= s else np.zeros(0, int)
        tf_, tc_ = _touches(pli), _touches(phi)
        if tf_ < 2 or tc_ < 2:
            continue
        return dict(s=s, t=t, floor=floor, ceil=ceil, atr=a, tol=tol, inside=ins, ft=tf_, ct=tc_,
                    drift=float(sl * (L - 1) / (ceil - floor)))
    return None


def _inner(h, l, b: dict, cfg: dict):
    s, t = b["s"], b["t"]; H = b["ceil"] - b["floor"]
    best = None
    for m in range(min(cfg["inner_max"], (t - s + 1) // 2), cfg["inner_min"] - 1, -1):
        lo, hi = float(l[t + 1 - m:t + 1].min()), float(h[t + 1 - m:t + 1].max())
        if (hi - lo) <= INNER_MAX_RATIO * H:
            best = dict(m=m, lo=lo, hi=hi, ratio=(hi - lo) / H); break
    m = cfg["inner_min"]
    lo, hi = float(l[t + 1 - m:t + 1].min()), float(h[t + 1 - m:t + 1].max())
    return best, (hi - lo) / H


def _excursions(h, l, c, b: dict):
    s, t, fl, ce, a, tol = b["s"], b["t"], b["floor"], b["ceil"], b["atr"], b["tol"]
    out = []
    for side in ("up", "down"):
        beyond = (c[s:t + 1] > ce + tol) if side == "up" else (c[s:t + 1] < fl - tol)
        i = 0; n = len(beyond)
        while i < n:
            if not beyond[i]:
                i += 1; continue
            j = i
            while j + 1 < n and beyond[j + 1]:
                j += 1
            ret = j + 1 < n                              # a close back inside after the run
            run = j - i + 1
            if i < 3:                                    # the move INTO the base is not an excursion out of it
                i = j + 1; continue
            if side == "up":
                peak = float(h[s + i:s + j + 1].max()); far = (peak - ce) / a; pct = (peak / ce - 1) * 100
            else:
                peak = float(l[s + i:s + j + 1].min()); far = (fl - peak) / a; pct = (peak / fl - 1) * 100
            if ret and run <= EXC_MAX_BARS and far >= EXC_ATR:
                out.append(dict(dir=side, i0=s + i, i1=s + j, bars=run, atr_beyond=round(far, 1), pct=round(pct, 1), peak=peak))
            i = j + 1
    return sorted(out, key=lambda e: e["i0"])


def _ds(g: pd.DataFrame, i: int) -> str:
    return str(g.date.iloc[i])[:10]


def _describe(b: dict, g: pd.DataFrame, h, l, c, v, cfg: dict) -> dict:
    s, t, fl, ce = b["s"], b["t"], b["floor"], b["ceil"]
    inner, r20 = _inner(h, l, b, cfg)
    exc = _excursions(h, l, c, b)
    H = ce - fl
    vm = float(np.nanmean(v[s:t + 1])) or np.nan
    m = inner["m"] if inner else cfg["inner_min"]
    pos = (c[t] - fl) / H
    return {
        "start": _ds(g, s), "end": _ds(g, t), "age": int(t - s + 1),
        "floor": round(fl, 4), "ceil": round(ce, 4), "height_pct": round((ce / fl - 1) * 100, 1), "height_atr": round(H / b["atr"], 1),
        "floor_touches": b["ft"], "ceil_touches": b["ct"], "inside_pct": round(b["inside"] * 100), "drift": round(b["drift"], 2),
        "typeA": inner is not None, "typeB": bool(exc),
        "inner": None if not inner else {"bars": inner["m"], "start": _ds(g, t + 1 - inner["m"]), "lo": round(inner["lo"], 4),
                                         "hi": round(inner["hi"], 4), "ratio": round(inner["ratio"], 2),
                                         "pos": "L" if (inner["lo"] + inner["hi"]) / 2 < fl + H / 3 else ("U" if (inner["lo"] + inner["hi"]) / 2 > ce - H / 3 else "M")},
        "recent_ratio": round(r20, 2),
        "excursions": [{"dir": e["dir"], "start": _ds(g, e["i0"]), "end": _ds(g, e["i1"]), "bars": e["bars"], "atr_beyond": e["atr_beyond"],
                        "pct": e["pct"], "peak": round(e["peak"], 4)} for e in exc],
        "vol_dry": round(float(np.nanmean(v[t + 1 - m:t + 1])) / vm, 2) if vm and np.isfinite(vm) else None,
        "pos": round(float(pos), 2), "pos_zone": "floor" if pos < 0.25 else ("ceiling" if pos > 0.75 else "middle"),
        "dist_ceil_pct": round((ce / c[t] - 1) * 100, 1), "dist_floor_pct": round((fl / c[t] - 1) * 100, 1),
        **_vol_map(b, g, h, l, c, v),
    }


SPIKE_X, SPIKE_GAP = 3.0, 5        # 🔊 volume map: spike = volume ≥ 3 × avg_vol_20d (as Spike-Zones); spikes ≤ 5 bars apart = one episode


def _vol_map(b: dict, g: pd.DataFrame, h, l, c, v) -> dict:
    """🔊 where inside the base the volume spikes sat and who won the bar (user 2026-11-09: "volumis spaikebi ... fasis ert
    diapazonSi drota ganmavlobaSi = akumulacia?"). One vote per episode = its biggest-volume bar.
    zone   floor   = the bar reached the bottom quarter (low ≤ floor + ¼ height, incl. a dip below the floor)
           ceiling = the bar reached the top quarter (high ≥ ceiling − ¼ height) without touching the floor quarter
           middle  = neither
    dir    ↑ = close in the upper half of the bar's range (buyers won), ↓ = lower half.
    absorb = floor ↑ episodes (Coil-Floor-like absorption); supply = ceiling ↓ episodes. Display only — 20 y: heavy volume at
    the ceiling was NULL (SHELF_BREAK_V1 0/3); absorption at a many-times-tested floor is the validated part (Coil-Floor)."""
    s_, t = b["s"], b["t"]
    if "avg_vol_20d" not in g.columns:
        return {}
    av = g.avg_vol_20d.to_numpy(float)
    fl, ce = b["floor"], b["ceil"]
    q = (ce - fl) / 4
    idx = [i for i in range(s_, t + 1) if np.isfinite(av[i]) and av[i] > 0 and np.isfinite(v[i]) and v[i] >= SPIKE_X * av[i]]
    eps: list[list[int]] = []
    for i in idx:
        if eps and i - eps[-1][-1] <= SPIKE_GAP:
            eps[-1].append(i)
        else:
            eps.append([i])
    m = {"floor": [0, 0], "middle": [0, 0], "ceiling": [0, 0]}
    spikes = []
    for e in eps:
        i = max(e, key=lambda j: v[j])
        z = "floor" if l[i] <= fl + q else ("ceiling" if h[i] >= ce - q else "middle")
        rng = h[i] - l[i]
        up = rng <= 0 or (c[i] - l[i]) / rng >= 0.5
        m[z][0 if up else 1] += 1
        spikes.append({"date": _ds(g, i), "zone": z, "dir": "up" if up else "down", "x": round(float(v[i] / av[i]), 1)})
    return {"vmap": m, "absorb_eps": m["floor"][0], "supply_eps": m["ceiling"][1], "spike_eps": len(eps), "spikes": spikes}


def _exit(b: dict, c: np.ndarray, h: np.ndarray, l: np.ndarray, until: int, run: int):
    """first close beyond the box after the base's last bar, up to `until`."""
    for i in range(b["t"] + 1, until + 1):
        if c[i] > b["ceil"] + b["tol"]:
            e = min(i + run, len(c) - 1)
            return dict(status="up", i=i, run_pct=round((h[i:e + 1].max() / c[i] - 1) * 100, 1) if e > i else None)
        if c[i] < b["floor"] - b["tol"]:
            e = min(i + run, len(c) - 1)
            return dict(status="down", i=i, run_pct=round((l[i:e + 1].min() / c[i] - 1) * 100, 1) if e > i else None)
    return None


RETEST_PCT = 0.03


def _retest(b: dict, c: np.ndarray, h: np.ndarray, l: np.ndarray, i_exit: int, until: int) -> dict:
    """after an UP exit at i_exit: first the price must move AWAY (a high ≥ ceiling + 1.5 ATR), then retest = a bar whose low comes
    back to within 3 % above the old ceiling (or below it) while the close stays above the ceiling; back_inside = the first later
    close under ceiling − ½ATR (the break failed). Bars ≤ until only."""
    ce, tol = b["ceil"], b["tol"]; first = last = None; nret = 0; back = None; away = False
    for j in range(i_exit + 1, until + 1):
        if c[j] < ce - tol:
            back = j; break
        if not away:
            away = h[j] >= ce + 1.5 * b["atr"]
            continue
        if l[j] <= ce * (1 + RETEST_PCT) and c[j] > ce:
            nret += 1; last = j; first = j if first is None else first
    return {"first": first, "last": last, "n": nret, "back": back}


def _retest_quality(g: pd.DataFrame, c: np.ndarray, j: int) -> dict:
    """🔁 ✓ / ✕ / · on the last retest bar j (BASE_RETEST_HIST_V1, seal eb1e4b8c7e59b044 → 0/3, H1 WEAK; forward BASE_RETEST_FWD_V1).
    quality ✓ = app CONSO on the bar (combo_engine conso_2809, = lake combo_sig:CONSO) ∧ close < $89 ∧ EMA200 rising (EMA200 > its value
    10 bars earlier) ∧ prior 20-bar return ≤ 9.5 %; bad ✕ = no CONSO ∨ close ≥ $89 ∨ EMA200 not rising; else ·. Display only:
    2013-21 quality − other retests +0.85 (block bound did not clear), bad − others −0.67 (NULL); the big early-reversal winners
    (VEEV 2026-07, NTAP 2026-04) sit in the ✕ group's tail. EMA200 here is warmed on the scan's 420 bars only."""
    try:
        import combo_engine as CE
        df = g[["open", "high", "low", "close", "volume"]].iloc[:j + 1].reset_index(drop=True)
        conso = bool(CE.compute_combo(df)["conso_2809"].iloc[-1])
    except Exception:
        conso = None
    e = pd.Series(c[:j + 1]).ewm(span=200, adjust=False).mean().to_numpy()
    up200 = bool(j >= 10 and e[j] > e[j - 10])
    r20 = float(c[j] / c[j - 20] - 1) if j >= 20 and c[j - 20] > 0 else float("nan")
    lt89 = bool(c[j] < 89)
    if conso is None:
        q = None
    elif conso and lt89 and up200 and r20 <= 0.095:
        q = "ok"
    elif (not conso) or (not lt89) or (not up200):
        q = "bad"
    else:
        q = "mid"
    return {"q": q, "conso": conso, "lt89": lt89, "ema200_up": up200, "ret20": round(r20 * 100, 1) if np.isfinite(r20) else None}


def _seq_stage(r: dict, rt: dict | None, n_last: int) -> str | None:
    """↓ shakeout → ↑ exit → retest (user 2026-11-09, ENLT): only bases with ≥ 1 run below the floor that came back.
    ready = still inside, price in the upper quarter · out = left up, no retest yet · retest = left up and came back to the old
    ceiling, close held above · failed = left up, then closed back inside."""
    if not any(e.get("dir") == "down" for e in (r.get("excursions") or [])):
        return None
    if r["status"] == "inside":
        return "ready" if r.get("pos_zone") == "ceiling" else None
    if r["status"] != "up" or rt is None:
        return None
    if rt["back"] is not None:
        return "failed"
    return "retest" if rt["n"] else "out"


def _arrays(g: pd.DataFrame, k: int):
    h, l, c, v = (g[x].to_numpy(float) for x in ("high", "low", "close", "volume"))
    atr = g.atr_14.to_numpy(float)
    atr = np.where(np.isfinite(atr) & (atr > 0), atr, np.nan)
    return h, l, c, v, atr, _pivots(l, k, False), _pivots(h, k, True)


def _seam(g: pd.DataFrame) -> bool:
    o = g.open.to_numpy(float); c = g.close.to_numpy(float)
    with np.errstate(divide="ignore", invalid="ignore"):
        jump = o[1:] / np.where(c[:-1] > 0, c[:-1], np.nan)
        return bool(np.nanmax(np.abs(np.log(jump))) >= np.log(3)) if len(jump) else False


def _py(o):
    if isinstance(o, dict):
        return {k: _py(v) for k, v in o.items()}
    if isinstance(o, list):
        return [_py(v) for v in o]
    return o.item() if isinstance(o, np.generic) else o


def scan(tf: str = "1d", recent: int | None = None, as_of: str | None = None) -> dict:
    tf = tf if tf in TF_CFG else "1d"
    cfg = TF_CFG[tf]
    recent = cfg["recent"] if recent is None else max(1, int(recent))
    key = ("bases", tf, recent, as_of)
    hit = _CACHE.get(key)
    if hit and time.time() - hit[0] < _TTL:
        return hit[1]
    t0 = time.time()
    df = _load(tf, as_of, cfg["lookback"])
    end = pd.Timestamp(df.date.max()).normalize() if len(df) else None
    rows = []
    for tk, g in df.groupby("ticker", sort=False):
        n = len(g)
        if n < cfg["min_len"] + recent + 5 or pd.Timestamp(g.date.iloc[-1]).normalize() < end:
            continue
        g = g.reset_index(drop=True)
        try:
            h, l, c, v, atr, pl, ph = _arrays(g, cfg["k"])
            if not (np.isfinite(c).all() and c[-1] > 0):
                continue
            b = _base_at(h, l, c, atr, pl, ph, n - 1, cfg); st = "inside"; ex = None
            if b is None:
                b = _base_at(h, l, c, atr, pl, ph, n - 1 - recent, cfg)
                if b is None:
                    continue
                ex = _exit(b, c, h, l, n - 1, cfg["run"])
                if ex is None:
                    continue
                st = ex["status"]
        except Exception as e:                           # one bad series must not kill the scan
            log.debug("bases %s: %s", tk, e)
            continue
        r = _describe(b, g, h, l, c, v, cfg)
        rt = _retest(b, c, h, l, ex["i"], n - 1) if ex and st == "up" else None
        r.update({"seq": _seq_stage({**r, "status": st}, rt, n - 1),
                  "retest_date": _ds(g, rt["first"]) if rt and rt["first"] is not None else None,
                  "retest_n": rt["n"] if rt else None,
                  "retest_bars_ago": int(n - 1 - rt["last"]) if rt and rt["last"] is not None else None,
                  "back_inside_date": _ds(g, rt["back"]) if rt and rt["back"] is not None else None,
                  "retest_q": _retest_quality(g, c, rt["last"]) if rt and rt["last"] is not None and rt["back"] is None else None})
        r.update({"ticker": tk, "status": st, "close": round(float(c[-1]), 2),
                  "break_date": _ds(g, ex["i"]) if ex else None, "bars_since_break": int(n - 1 - ex["i"]) if ex else None,
                  "now_vs_box_pct": round((c[-1] / (r["ceil"] if st == "up" else r["floor"]) - 1) * 100, 1) if ex else None,
                  "dollar_vol_m": _dv_m(v, c[-1], tf), "atr_pct": round(float(atr[-1]) / c[-1] * 100, 2) if np.isfinite(atr[-1]) else None,
                  "seam": _seam(g.iloc[b["s"]:])})
        r.pop("spikes", None)                         # the list is for the chart (for_ticker); the scan keeps the counts
        rows.append(_py(r))
    rows.sort(key=lambda r: (r["status"] != "inside", -r["age"]))
    res = {"as_of": str(df.date.max())[:10] if len(df) else None, "tf": tf, "count": len(rows), "rows": rows,
           "params": {**cfg, "inside": INSIDE, "drift": DRIFT, "atr_h": [MIN_ATR_H, MAX_ATR_H], "inner_ratio": INNER_MAX_RATIO,
                      "exc_atr": EXC_ATR, "exc_max_bars": EXC_MAX_BARS, "recent": recent},
           "secs": round(time.time() - t0, 1)}
    if len(_CACHE) > 8:
        _CACHE.clear()
    _CACHE[key] = (time.time(), res)
    return res


COOL = 20      # a same-direction exit ≤ 20 bars after the last MARKED one is not a new mark (exit, back in, out again)


def track_causal(h, l, c, atr, pl, ph, cfg: dict, cool: int = COOL, base_fn=None):
    """The bases, CAUSALLY (2026-12-06 — the same tracking as the 🧩 Struct layer and the TradingView script
    "261206 Structure Confluence"): _base_at at EVERY bar; a detection that overlaps the tracked base (≥ 50 % of the shorter box,
    or floor and ceiling within 1.5 ATR) continues it and the longest box seen is its exit box; a bar without a detection that
    closes beyond that box ± ½ATR is the exit. After an exit, detections overlapping the exited box ≥ 50 % are the same
    structure seen again and are ignored until a close is back inside that box. Nothing is revised later.
    Returns (bases, marks): bases = [{first, last, rep, latest, rep0, exit: (i, 'up'|'down') | None}] oldest first (a base without an
    exit that is not the last one was replaced by a different box); marks = the exits, minus a same-direction exit ≤ cool bars
    after the last marked one.
    base_fn: replaces _base_at (same signature) — the nightly 🧩 STRUCT store passes a memo of last night's results (_base_at at
    bar t depends only on bars ≤ t); None = _base_at (the chart / live path)."""
    n = len(c)
    cur, bases, exits, gone = None, [], [], None
    last_mark = {"up": -10 ** 9, "down": -10 ** 9}
    ovl = lambda b, r: min(b["t"], r["t"]) - max(b["s"], r["s"]) >= 0.5 * min(b["t"] - b["s"], r["t"] - r["s"])
    bfn = base_fn or _base_at
    for t in range(cfg["min_len"] - 1, n):
        b = bfn(h, l, c, atr, pl, ph, t, cfg)
        if gone is not None and gone["floor"] - gone["tol"] <= c[t] <= gone["ceil"] + gone["tol"]:
            gone = None                                  # price is back inside the exited box → it may be a base again
        if b is not None and cur is None and gone is not None and ovl(b, gone):
            b = None                                     # the structure that was just left, seen again → not a new base
        if b is not None:
            if cur is not None:
                rep = cur["rep"]
                same = ovl(b, rep) or (abs(b["floor"] - rep["floor"]) <= 1.5 * b["atr"] and abs(b["ceil"] - rep["ceil"]) <= 1.5 * b["atr"])
            else:
                same = False
            if same:
                cur["last"] = t; cur["latest"] = b
                if b["t"] - b["s"] >= cur["rep"]["t"] - cur["rep"]["s"]:
                    cur["rep"] = b
            else:
                if cur is not None:
                    bases.append({**cur, "exit": None})
                cur = {"first": t, "last": t, "rep": b, "latest": b, "rep0": b}   # rep0 = the box as first seen (▭ chain, known at `first`)
        elif cur is not None:
            r = cur["rep"]
            dr = "up" if c[t] > r["ceil"] + r["tol"] else "down" if c[t] < r["floor"] - r["tol"] else None
            if dr:
                if t - last_mark[dr] > cool:
                    exits.append({"i": t, "dir": dr, "kind": "box"}); last_mark[dr] = t
                bases.append({**cur, "exit": (t, dr)})
                gone, cur = r, None
    if cur is not None:
        bases.append({**cur, "exit": None})
    return bases, exits


def for_ticker(ticker: str, tf: str = "1d", lookback: int = 1000, as_of: str | None = None) -> dict:
    """Chart + history list: every base of the ticker's last `lookback` bars (newest first), tracked CAUSALLY (track_causal) —
    each base is shown as it was known on each bar; a breakout that failed and came back is an exit, and the price coming back
    starts a new base. status: inside (still tracked) · up / down (exit) · ended (the detector moved to a different box with no
    exit). Replaces the hindsight grouping (for_ticker_hindsight), whose historical exits were only the breakouts that kept
    going: 150 liquid tickers 2021-26, raw 20 bars after the exit, up +8.3 % (81 % win) vs causal +1.6 % (53 %)."""
    tf = tf if tf in TF_CFG else "1d"
    cfg = TF_CFG[tf]
    key = (ticker.upper(), tf, lookback, as_of)
    hit = _FT_CACHE.get(key)
    if hit and time.time() - hit[0] < _TTL:
        return hit[1]
    g = _load(tf, as_of, lookback, ticker.upper()).reset_index(drop=True)
    n = len(g)
    if n < cfg["min_len"] + 5:
        return {"ticker": ticker.upper(), "tf": tf, "bars": n, "bases": []}
    h, l, c, v, atr, pl, ph = _arrays(g, cfg["k"])
    tracked, _ = track_causal(h, l, c, atr, pl, ph, cfg)
    out = []
    for i, tb in enumerate(tracked):
        rep, lat = tb["rep"], tb["latest"]
        b = {**rep, "t": tb["last"], "first_t": tb["first"]}
        nar = lat if lat is not rep and (lat["ceil"] - lat["floor"]) <= 0.75 * (rep["ceil"] - rep["floor"]) else None
        r = _describe(b, g, h, l, c, v, cfg)
        ex = tb["exit"]
        nxt = tracked[i + 1]["first"] if i + 1 < len(tracked) else None
        st = ex[1] if ex else ("inside" if i == len(tracked) - 1 else "ended")
        run_pct = None
        if ex:
            j = ex[0]; e = min(j + cfg["run"], n - 1)
            if e > j:
                run_pct = round(((h[j:e + 1].max() if st == "up" else l[j:e + 1].min()) / c[j] - 1) * 100, 1)
            if st == "up":                               # retest window: up to the next base or 60 bars after the exit
                nb = nxt if nxt is not None else n - 1
                rt = _retest(b, c, h, l, j, min(n - 1, max(nb, j + 1), j + 60))
                r.update({"retest_date": _ds(g, rt["first"]) if rt["first"] is not None else None, "retest_n": rt["n"],
                          "back_inside_date": _ds(g, rt["back"]) if rt["back"] is not None else None,
                          "shake_n": sum(1 for x in (r.get("excursions") or []) if x.get("dir") == "down")})
        r.update({"seen_from": _ds(g, tb["first"]), "status": st, "break_date": _ds(g, ex[0]) if ex else None,
                  "run_pct": run_pct, "next_base": _ds(g, nxt) if nxt is not None else None,
                  "narrowed_to": None if nar is None else {"start": _ds(g, nar["s"]), "floor": round(nar["floor"], 4),
                                                           "ceil": round(nar["ceil"], 4),
                                                           "ratio": round((nar["ceil"] - nar["floor"]) / (rep["ceil"] - rep["floor"]), 2)}})
        if nar is not None:
            r["typeA"] = True
        out.append(_py(r))
    res = {"ticker": ticker.upper(), "tf": tf, "bars": n, "first_bar": _ds(g, 0), "bases": out[::-1], "causal": True}
    if len(_FT_CACHE) > 64:                              # its own cache — never evicts the universe scan's
        _FT_CACHE.clear()
    _FT_CACHE[key] = (time.time(), res)
    return res


def for_ticker_hindsight(ticker: str, tf: str = "1d", lookback: int = 1000, as_of: str | None = None) -> dict:
    """⚠️ HINDSIGHT — the pre-2026-12-06 chart history, kept only for audits (research_out/structure_confluence_desc/converge.py).
    Every base of the ticker's last `lookback` bars (newest first) — the detector run as of every `hist_step`-th bar,
    consecutive detections of one box merged; each base carries its final box and how it ended. The merge uses later
    detections, so a failed breakout disappears into the base and only breakouts that kept going are labelled."""
    tf = tf if tf in TF_CFG else "1d"
    cfg = TF_CFG[tf]
    g = _load(tf, as_of, lookback, ticker.upper()).reset_index(drop=True)
    n = len(g)
    if n < cfg["min_len"] + 5:
        return {"ticker": ticker.upper(), "tf": tf, "bars": n, "bases": []}
    h, l, c, v, atr, pl, ph = _arrays(g, cfg["k"])
    eps: list[dict] = []
    ts = list(range(cfg["min_len"] - 1, n, cfg["hist_step"]))
    if ts[-1] != n - 1:
        ts.append(n - 1)
    for t in ts:
        b = _base_at(h, l, c, atr, pl, ph, t, cfg)
        if b is None:
            continue
        last = eps[-1] if eps else None
        same = last is not None and b["s"] <= last["t"] and t - last["t"] <= 3 * cfg["hist_step"] and \
            abs(b["floor"] - last["floor"]) <= 1.5 * b["atr"] and abs(b["ceil"] - last["ceil"]) <= 1.5 * b["atr"]
        if same:
            eps[-1] = {**b, "s": min(b["s"], last["s"]), "first_t": last["first_t"]}
        else:
            eps.append({**b, "first_t": t})
    # one base seen from several as-of bars can come out as overlapping boxes (a wide one, then a narrower one inside it):
    # overlapping ≥ 50 % of the shorter → one base = the longest box, carried to the group's last bar; the latest narrower box
    # becomes its 'narrowed_to' (the "wide first, then narrower" shape)
    grp: list[list[dict]] = []
    for b in eps:
        if grp:
            q = max(grp[-1], key=lambda x: x["t"] - x["s"])
            ov = min(b["t"], q["t"]) - max(b["s"], q["s"])
            if ov >= 0.5 * min(b["t"] - b["s"], q["t"] - q["s"]):
                grp[-1].append(b); continue
        grp.append([b])
    eps = []
    for gg in grp:
        rep_ = max(gg, key=lambda x: x["t"] - x["s"]); last = max(gg, key=lambda x: x["t"])
        b = {**rep_, "t": last["t"], "first_t": min(x["first_t"] for x in gg)}
        nar = last if last is not rep_ and (last["ceil"] - last["floor"]) <= 0.75 * (rep_["ceil"] - rep_["floor"]) else None
        b["narrowed_to"] = None if nar is None else {"start": _ds(g, nar["s"]), "floor": round(nar["floor"], 4), "ceil": round(nar["ceil"], 4),
                                                     "ratio": round((nar["ceil"] - nar["floor"]) / (rep_["ceil"] - rep_["floor"]), 2)}
        eps.append(b)
    out = []
    for i, b in enumerate(eps):
        nxt = eps[i + 1]["first_t"] if i + 1 < len(eps) else n - 1
        ex = _exit(b, c, h, l, n - 1, cfg["run"])
        r = _describe(b, g, h, l, c, v, cfg)
        if ex and ex["status"] == "up":                  # retest window: up to the next base or 60 bars after the exit
            nb = eps[i + 1]["first_t"] if i + 1 < len(eps) else n - 1
            rt = _retest(b, c, h, l, ex["i"], min(n - 1, max(nb, ex["i"] + 1), ex["i"] + 60))
            r.update({"retest_date": _ds(g, rt["first"]) if rt["first"] is not None else None, "retest_n": rt["n"],
                      "back_inside_date": _ds(g, rt["back"]) if rt["back"] is not None else None,
                      "shake_n": sum(1 for e in (r.get("excursions") or []) if e.get("dir") == "down")})
        r.update({"seen_from": _ds(g, b["first_t"]),
                  "status": ex["status"] if ex else "inside", "break_date": _ds(g, ex["i"]) if ex else None,
                  "run_pct": ex["run_pct"] if ex else None, "next_base": _ds(g, nxt) if i + 1 < len(eps) else None,
                  "narrowed_to": b.get("narrowed_to")})
        if b.get("narrowed_to"):
            r["typeA"] = True
        out.append(_py(r))
    return {"ticker": ticker.upper(), "tf": tf, "bars": n, "first_bar": _ds(g, 0), "bases": out[::-1]}
