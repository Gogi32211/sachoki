"""
ai_journal/spike_zones.py — repeated volume spikes inside ONE price band, spread over months.

Example (user, 2026-11-03): AXTI 2025 — 4-11× volume spikes at $2.2-2.6 on 02-19, 06-12 and 08-20,
with the price far below the band in between. This is a WATCHLIST filter, not a buy signal:
SHELF_BREAK_V1 (the heavy-volume ceiling cousin) was 0/3 NULL on 20 years.

Definition (daily bars, everything ≤ as_of):
  spike    = bar with volume ≥ vol_x × avg_vol_20d
  episode  = spikes ≤ MERGE_GAP bars apart are one episode
  zone     = a price P inside the [low, high] of a spike bar of ≥ min_eps different episodes (per episode its
             biggest-volume bar containing P); band = [median low, median high] of those bars
  span     = first → last episode in the band, ≥ min_span bars (months, not one burst)
  seam     = an open ≥ 3× or ≤ ⅓ of the prior close in the window (unadjusted split suspect — the UI hides it by default)
One ticker can carry several zones (non-overlapping bands, best first).
"""
from __future__ import annotations

import logging
import time

import numpy as np
import pandas as pd

from .db import get_analytics_conn

log = logging.getLogger(__name__)

LOOKBACK = 180      # trading bars (~9 months)
VOL_X = 3.0
MIN_EPS = 3
MIN_SPAN = 40       # bars between the first and last episode
MERGE_GAP = 5
MAX_ZONES = 3

_CACHE: dict = {}
_TTL = 600


def _bars_sql(as_of_clause: str, lookback: int, ticker: str | None = None) -> str:
    tk = f"AND ticker = '{ticker}'" if ticker else ""
    return f"""
        WITH d AS (SELECT DISTINCT date FROM bars WHERE universe <> 'index' {as_of_clause}
                   ORDER BY date DESC LIMIT {lookback}),
             b AS (SELECT ticker, date, open, high, low, close, volume, avg_vol_20d, atr_14
                   FROM bars WHERE universe <> 'index' {tk}
                     AND date >= (SELECT min(date) FROM d) AND date <= (SELECT max(date) FROM d)
                   QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1)
        SELECT * FROM b ORDER BY ticker, date"""


def _episodes(dates: np.ndarray, pos: np.ndarray, lo: np.ndarray, hi: np.ndarray, vm: np.ndarray):
    """pos = bar index within the ticker's window; spikes only. Spikes ≤ MERGE_GAP bars apart = one episode."""
    eps = []
    for i in range(len(pos)):
        b = dict(date=dates[i], pos=int(pos[i]), low=float(lo[i]), high=float(hi[i]), vol_mult=float(vm[i]))
        if eps and pos[i] - eps[-1][-1]["pos"] <= MERGE_GAP:
            eps[-1].append(b)
        else:
            eps.append([b])
    return eps


def _cover(eps: list, p: float) -> list:
    """Per episode, its biggest-volume spike bar whose [low, high] contains p (episodes without one are skipped)."""
    out = []
    for ep in eps:
        bs = [b for b in ep if b["low"] <= p <= b["high"]]
        if bs:
            out.append((ep, max(bs, key=lambda b: b["vol_mult"])))
    return out


def _zones(eps: list, min_eps: int, min_span: int):
    """Greedy: the price covered by the most episodes (tie → bigger summed volume), then remove those episodes.
    Max interval coverage is reached at some bar's low, so the spike lows are the candidate prices."""
    out, left = [], list(eps)
    while len(left) >= min_eps and len(out) < MAX_ZONES:
        best = None
        for p in sorted({b["low"] for ep in left for b in ep}):
            cov = _cover(left, p)
            if len(cov) < min_eps:
                continue
            first = min(b["pos"] for _, b in cov); last = max(b["pos"] for _, b in cov)
            if last - first < min_span:
                continue
            key = (len(cov), sum(b["vol_mult"] for _, b in cov))
            if best is None or key > best[0]:
                best = (key, cov)
        if best is None:
            break
        used = [id(ep) for ep, _ in best[1]]
        out.append(sorted((b for _, b in best[1]), key=lambda b: b["pos"]))
        left = [ep for ep in left if id(ep) not in used]
    return out


def _visits(close: np.ndarray, zl: float, zh: float, start: int) -> int:
    """Times price came back INTO the band after closing outside it, from the first episode on."""
    inside = (close[start:] >= zl) & (close[start:] <= zh)
    return int(np.sum(inside[1:] & ~inside[:-1])) + int(inside[0]) if len(inside) else 0


def _scan_frame(df: pd.DataFrame, vol_x: float, min_eps: int, min_span: int) -> list[dict]:
    rows = []
    for tk, g in df.groupby("ticker", sort=False):
        if len(g) < min_span + 5:
            continue
        av = g.avg_vol_20d.to_numpy(float); vol = g.volume.to_numpy(float)
        sp = np.flatnonzero((av > 0) & (vol >= vol_x * av) & (g.high.to_numpy() > g.low.to_numpy()))
        if len(sp) < min_eps:
            continue
        d = g.date.astype(str).to_numpy(); lo = g.low.to_numpy(float); hi = g.high.to_numpy(float)
        eps = _episodes(d[sp], sp, lo[sp], hi[sp], vol[sp] / av[sp])
        if len(eps) < min_eps:
            continue
        zs = _zones(eps, min_eps, min_span)
        if not zs:
            continue
        close = g.close.to_numpy(float); last = close[-1]; atr = float(g.atr_14.iloc[-1] or 0)
        av_last = float(av[-1] or 0)
        op = g.open.to_numpy(float); jump = op[1:] / np.where(close[:-1] > 0, close[:-1], np.nan)
        with np.errstate(divide="ignore", invalid="ignore"):
            seam = bool(np.nanmax(np.abs(np.log(jump))) >= np.log(3)) if len(jump) else False     # split / basis seam suspect
        for k, cov in enumerate(zs):
            zl = float(np.median([e["low"] for e in cov])); zh = float(np.median([e["high"] for e in cov]))
            if last > zh:
                rel, dist = "above", (last / zh - 1) * 100
            elif last < zl:
                rel, dist = "below", (last / zl - 1) * 100
            else:
                rel, dist = "inside", 0.0
            rows.append({
                "ticker": tk, "zone_rank": k + 1, "zone_low": round(zl, 4), "zone_high": round(zh, 4),
                "zone_width_pct": round((zh / zl - 1) * 100, 1) if zl > 0 else None,
                "n_episodes": len(cov),
                "max_vol_mult": round(max(e["vol_mult"] for e in cov), 1),
                "sum_vol_mult": round(sum(e["vol_mult"] for e in cov), 1),
                "first_spike": cov[0]["date"], "last_spike": cov[-1]["date"],
                "span_bars": int(cov[-1]["pos"] - cov[0]["pos"]),
                "bars_since_last": int(len(g) - 1 - cov[-1]["pos"]),
                "spike_dates": [e["date"] for e in cov],
                "spike_mults": [round(e["vol_mult"], 1) for e in cov],
                "visits": _visits(close, zl, zh, int(cov[0]["pos"])),
                "close": round(last, 4), "rel": rel, "dist_pct": round(dist, 1),
                "dist_atr": round((last - (zh if rel == "above" else zl)) / atr, 2) if atr > 0 and rel != "inside" else 0.0,
                "dollar_vol_m": round(av_last * last / 1e6, 2),
                "atr_pct": round(atr / last * 100, 2) if last > 0 else None, "seam": seam,
            })
    return rows


def scan(lookback: int = LOOKBACK, vol_x: float = VOL_X, min_eps: int = MIN_EPS,
         min_span: int = MIN_SPAN, as_of: str | None = None) -> dict:
    key = (lookback, vol_x, min_eps, min_span, as_of)
    hit = _CACHE.get(key)
    if hit and time.time() - hit[0] < _TTL:
        return hit[1]
    t0 = time.time()
    clause = f"AND date <= DATE '{as_of}'" if as_of else ""
    with get_analytics_conn() as c:
        df = c.execute(_bars_sql(clause, lookback)).df()
        meta = {}
        try:
            meta = {r[0]: r[1:] for r in c.execute(
                "SELECT ticker, any_value(universe) FROM bars WHERE universe <> 'index' GROUP BY 1").fetchall()}
        except Exception:
            pass
    rows = _scan_frame(df, vol_x, min_eps, min_span)
    for r in rows:
        r["universe"] = (meta.get(r["ticker"]) or [None])[0]
    rows.sort(key=lambda r: (-r["n_episodes"], -r["sum_vol_mult"]))
    res = {"as_of": str(df.date.max())[:10] if len(df) else None,
           "params": {"lookback": lookback, "vol_x": vol_x, "min_eps": min_eps, "min_span": min_span, "merge_gap": MERGE_GAP},
           "count": len(rows), "n_tickers": len({r["ticker"] for r in rows}), "rows": rows,
           "secs": round(time.time() - t0, 1)}
    if len(_CACHE) > 8:
        _CACHE.clear()
    _CACHE[key] = (time.time(), res)
    return res


def zones_for_ticker(ticker: str, lookback: int = LOOKBACK, vol_x: float = VOL_X,
                     min_eps: int = MIN_EPS, min_span: int = MIN_SPAN, as_of: str | None = None) -> dict:
    clause = f"AND date <= DATE '{as_of}'" if as_of else ""
    with get_analytics_conn() as c:
        df = c.execute(_bars_sql(clause, lookback, ticker.upper())).df()
    rows = _scan_frame(df, vol_x, min_eps, min_span)
    # CodeCandleChart zone contract: zone_low/zone_high/trigger_date (+ spike_dates recoloured)
    zones = [{**r, "trigger_date": r["last_spike"], "kind": f"{r['n_episodes']}×spike",
              "trigger_vol_mult": r["max_vol_mult"]} for r in rows]
    return {"ticker": ticker.upper(), "zones": zones}


# ── ↩️ Spike-bar RETEST: spike → price leaves ABOVE the spike candle → comes back into it within `within` bars and
#    CLOSES above it again (user, 2026-11-03: "spike, then soon a retest of the spike bar and a close above its zone").
#    Watchlist / display only — untested against returns.
RT_WITHIN = 10      # retest must happen ≤ this many bars after the spike episode
RT_RECENT = 5       # show events whose retest bar is among the last N bars
RT_GAP = 2          # spikes ≤ 2 bars apart = one episode; the episode's biggest-volume bar is the spike candle


def _retest_frame(df: pd.DataFrame, vol_x: float, within: int, recent: int, zone: str) -> list[dict]:
    rows = []
    for tk, g in df.groupby("ticker", sort=False):
        n = len(g)
        if n < 25:
            continue
        av = g.avg_vol_20d.to_numpy(float); vol = g.volume.to_numpy(float)
        o = g.open.to_numpy(float); h = g.high.to_numpy(float); lo = g.low.to_numpy(float); c = g.close.to_numpy(float)
        sp = np.flatnonzero((av > 0) & (vol >= vol_x * av) & (h > lo))
        if not len(sp):
            continue
        d = g.date.astype(str).to_numpy(); atr = g.atr_14.to_numpy(float)
        eps = []
        for i in sp:
            if eps and i - eps[-1][-1] <= RT_GAP:
                eps[-1].append(int(i))
            else:
                eps.append([int(i)])
        jump = o[1:] / np.where(c[:-1] > 0, c[:-1], np.nan)
        with np.errstate(divide="ignore", invalid="ignore"):
            seam = bool(np.nanmax(np.abs(np.log(jump))) >= np.log(3)) if len(jump) else False
        for ep in eps:
            s = max(ep, key=lambda i: vol[i] / av[i])
            top, bot = (h[s], lo[s]) if zone == "range" else (max(o[s], c[s]), min(o[s], c[s]))
            if top <= bot:
                continue
            left = False; hit = None; peak = top
            for r in range(s + 1, min(n, ep[-1] + 1 + within)):
                if left and r > ep[-1] and lo[r] <= top and c[r] > top:
                    hit = r; break
                if c[r] < bot:                       # zone broken before any retest → no event
                    break
                if c[r] > top:
                    left = True
                peak = max(peak, h[r])
            if hit is None or n - 1 - hit >= recent:
                continue
            last = c[-1]
            rel = "above" if last > top else "below" if last < bot else "inside"
            dist = (last / top - 1) * 100 if rel == "above" else (last / bot - 1) * 100 if rel == "below" else 0.0
            a = float(atr[-1] or 0)
            rows.append({
                "ticker": tk, "spike_date": d[s], "spike_mult": round(float(vol[s] / av[s]), 1),
                "spike_green": bool(c[s] >= o[s]), "spike_ret_pct": round((c[s] / c[s - 1] - 1) * 100, 1) if s and c[s - 1] > 0 else None,
                "zone_low": round(float(bot), 4), "zone_high": round(float(top), 4), "zone_kind": zone,
                "zone_width_pct": round((top / bot - 1) * 100, 1) if bot > 0 else None,
                "run_above_pct": round((peak / top - 1) * 100, 1),            # how far it went above the candle before coming back
                "retest_date": d[hit], "bars_to_retest": int(hit - s),
                "retest_low": round(float(lo[hit]), 4), "retest_close": round(float(c[hit]), 4),
                "retest_depth_pct": round(min((top - lo[hit]) / (top - bot), 9.99) * 100),   # 0 = touched the top, 100 = the bottom
                "undercut": bool(lo[hit] < bot),                                     # wick went through the whole candle
                "retest_vol_mult": round(float(vol[hit] / av[hit]), 2) if av[hit] > 0 else None,
                "bars_since_retest": int(n - 1 - hit),
                "close": round(float(last), 4), "rel": rel, "dist_pct": round(dist, 1),
                "dollar_vol_m": round(float(av[-1] or 0) * last / 1e6, 2),
                "atr_pct": round(a / last * 100, 2) if last > 0 else None, "seam": seam,
            })
    return rows


def retest_scan(vol_x: float = VOL_X, within: int = RT_WITHIN, recent: int = RT_RECENT, zone: str = "range",
                as_of: str | None = None) -> dict:
    zone = "body" if zone == "body" else "range"
    key = ("rt", vol_x, within, recent, zone, as_of)
    hit = _CACHE.get(key)
    if hit and time.time() - hit[0] < _TTL:
        return hit[1]
    t0 = time.time()
    clause = f"AND date <= DATE '{as_of}'" if as_of else ""
    with get_analytics_conn() as c:
        df = c.execute(_bars_sql(clause, within + recent + RT_GAP + 25)).df()
    rows = _retest_frame(df, vol_x, within, recent, zone)
    rows.sort(key=lambda r: (r["bars_since_retest"], -r["spike_mult"]))
    res = {"as_of": str(df.date.max())[:10] if len(df) else None,
           "params": {"vol_x": vol_x, "within": within, "recent": recent, "zone": zone, "gap": RT_GAP},
           "count": len(rows), "n_tickers": len({r["ticker"] for r in rows}), "rows": rows,
           "secs": round(time.time() - t0, 1)}
    _CACHE[key] = (time.time(), res)
    return res


def retest_for_ticker(ticker: str, vol_x: float = VOL_X, within: int = RT_WITHIN, recent: int = 250,
                      zone: str = "range", as_of: str | None = None) -> dict:
    """Chart overlay: every spike-bar retest of the last `recent` bars (newest first, max 3 drawn as zones)."""
    zone = "body" if zone == "body" else "range"
    clause = f"AND date <= DATE '{as_of}'" if as_of else ""
    with get_analytics_conn() as c:
        df = c.execute(_bars_sql(clause, within + recent + RT_GAP + 25, ticker.upper())).df()
    rows = sorted(_retest_frame(df, vol_x, within, recent, zone), key=lambda r: r["bars_since_retest"])
    zones = [{**r, "trigger_date": r["spike_date"], "spike_dates": [r["spike_date"], r["retest_date"]],
              "kind": "spike→RT", "trigger_vol_mult": r["spike_mult"]} for r in rows[:MAX_ZONES]]
    return {"ticker": ticker.upper(), "zones": zones, "events": rows}
