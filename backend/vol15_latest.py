"""💥15m O / C / M for every ticker's latest session — the Ultra-screener side of the Superchart cell.

The Superchart computes these per ticker inside /api/bar_signals; a screener row needs the same three
numbers for thousands of tickers at once, so they are read here in ONE query over the last few days of
the 15m DB and cached until that file changes.

  O = first 15m bar ÷ middle-bar mean   (opening 15 min)
  C = last 15m bar  ÷ middle-bar mean   (closing auction)
  M = biggest middle bar ÷ middle-bar mean
  middle bars = every bar of the session except the first and the last (same SQL as main.api_bar_signals)

Values are rounded to 0.1 exactly as the Superchart receives them, so the zone a screener filter
selects is the zone the Superchart cell paints.
"""
from __future__ import annotations

import logging
import os
import threading

log = logging.getLogger(__name__)
_LOCK = threading.Lock()
_CACHE: dict = {"key": None, "map": {}}
LOOKBACK_DAYS = 10
NORM_DAYS = 120       # calendar days read for the C norm (≥ 60 sessions)
NORM_N, NORM_MIN = 60, 40
REL_Q = 0.70          # 🩵 relative blue: O and M at/above this percentile of the ticker's own previous 120 sessions (user 2026-10-12)


def _r1(x):
    return round(float(x), 1) if x is not None else None


def latest_vol15_map() -> dict:
    """{TICKER: {"date": 'YYYY-MM-DD', "o": O, "c": C, "m": M}} for each ticker's newest 15m session."""
    import duckdb
    from studio.db import tf_db_path
    path = tf_db_path("15m")
    try:
        key = (path, os.path.getmtime(path))
    except OSError:
        return {}
    with _LOCK:
        if _CACHE["key"] == key:
            return _CACHE["map"]
        con = duckdb.connect(path, read_only=True)
        try:
            rows = con.execute(f"""
                WITH b AS (SELECT ticker, CAST(date AS DATE) d, date t, volume v FROM bars
                           WHERE volume > 0 AND date >= current_date - INTERVAL {LOOKBACK_DAYS} DAY),
                last AS (SELECT ticker, max(d) d FROM b GROUP BY ticker),
                bb AS (SELECT b.* FROM b JOIN last USING (ticker, d)),
                g AS (SELECT ticker, d, min(t) tf, max(t) tl, count(*) n, sum(v) sv,
                             arg_min(v, t) vf, arg_max(v, t) vl FROM bb GROUP BY ticker, d HAVING count(*) >= 3),
                mm AS (SELECT bb.ticker, max(bb.v) midmax FROM bb JOIN g USING (ticker, d)
                       WHERE bb.t > g.tf AND bb.t < g.tl GROUP BY bb.ticker)
                SELECT g.ticker, CAST(g.d AS VARCHAR),
                       g.vf / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0),
                       g.vl / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0),
                       mm.midmax / nullif((g.sv - g.vf - g.vl) / (g.n - 2), 0)
                FROM g LEFT JOIN mm USING (ticker)""").fetchall()
            # C norm (REL_OCM_V1): median close_x of the previous 60 sessions (min 40), per ticker
            norm = dict(con.execute(f"""
                WITH b AS (SELECT ticker, CAST(date AS DATE) d, date t, volume v FROM bars
                           WHERE volume > 0 AND date >= current_date - INTERVAL {NORM_DAYS} DAY),
                g AS (SELECT ticker, d, count(*) n, sum(v) sv, arg_min(v, t) vf, arg_max(v, t) vl
                      FROM b GROUP BY ticker, d HAVING count(*) >= 3),
                cx AS (SELECT ticker, d, vl / nullif((sv - vf - vl) / (n - 2), 0) c,
                              row_number() OVER (PARTITION BY ticker ORDER BY d DESC) rk FROM g)
                SELECT ticker, CASE WHEN count(*) >= {NORM_MIN} THEN median(c) END
                FROM cx WHERE rk BETWEEN 2 AND {NORM_N + 1} GROUP BY ticker""").fetchall())
            # 🩵 relative blue: this ticker's own REL_Q percentile of O and of M over the previous 120 sessions (min 60)
            q90 = {r[0]: (r[1], r[2]) for r in con.execute(f"""
                WITH b AS (SELECT ticker, CAST(date AS DATE) d, date t, volume v FROM bars
                           WHERE volume > 0 AND date >= current_date - INTERVAL 200 DAY),
                g AS (SELECT ticker, d, min(t) tf, max(t) tl, count(*) n, sum(v) sv, arg_min(v, t) vf, arg_max(v, t) vl
                      FROM b GROUP BY ticker, d HAVING count(*) >= 3),
                mm AS (SELECT b.ticker, b.d, max(b.v) mx FROM b JOIN g USING (ticker, d) WHERE b.t > g.tf AND b.t < g.tl GROUP BY 1, 2),
                x AS (SELECT g.ticker, vf / nullif((sv - vf - vl) / (n - 2), 0) o, mx / nullif((sv - vf - vl) / (n - 2), 0) m,
                             row_number() OVER (PARTITION BY g.ticker ORDER BY g.d DESC) rk FROM g JOIN mm USING (ticker, d))
                SELECT ticker, CASE WHEN count(*) >= 60 THEN quantile_cont(o, {REL_Q}) END,
                               CASE WHEN count(*) >= 60 THEN quantile_cont(m, {REL_Q}) END
                FROM x WHERE rk BETWEEN 2 AND 121 GROUP BY ticker""").fetchall()}
            # previous session's C (raw) — the TURN% state needs "C vs yesterday"
            cprev = dict(con.execute(f"""
                WITH b AS (SELECT ticker, CAST(date AS DATE) d, date t, volume v FROM bars
                           WHERE volume > 0 AND date >= current_date - INTERVAL {LOOKBACK_DAYS + 10} DAY),
                g AS (SELECT ticker, d, count(*) n, sum(v) sv, arg_min(v, t) vf, arg_max(v, t) vl
                      FROM b GROUP BY ticker, d HAVING count(*) >= 3),
                cx AS (SELECT ticker, vl / nullif((sv - vf - vl) / (n - 2), 0) c,
                              row_number() OVER (PARTITION BY ticker ORDER BY d DESC) rk FROM g)
                SELECT ticker, c FROM cx WHERE rk = 2""").fetchall())
        finally:
            con.close()
        m = {}
        for t, d, o, c, mx in rows:
            nm = norm.get(t)
            qq = q90.get(t, (None, None))
            m[str(t).upper()] = {"date": d[:10], "o": _r1(o), "c": _r1(c), "m": _r1(mx),
                                 "oqrel": round(qq[0], 2) if qq[0] is not None else None,
                                 "mqrel": round(qq[1], 2) if qq[1] is not None else None,
                                 "crel": round(c / nm, 2) if (c is not None and nm) else None,
                                 "raw": (o, c, mx, (c / nm) if (c is not None and nm) else None, cprev.get(t))}
        _CACHE.update(key=key, map=m)
        log.info("vol15_latest: %d tickers", len(m))
        return m


_LOC: dict = {"key": None, "map": {}}


def latest_location_map() -> dict:
    """{TICKER: (date, st)} — TURN% location code for each ticker's latest daily bar (1d DB, cached on mtime)."""
    import duckdb
    import turn_pct as tp
    from studio.paths import ANALYTICS_DB
    from studio.db import UNIVERSE_PRIORITY_SQL
    key = os.path.getmtime(ANALYTICS_DB)
    if _LOC["key"] == key:
        return _LOC["map"]
    con = duckdb.connect(ANALYTICS_DB, read_only=True)
    try:
        df = con.execute(f"""
            WITH r AS (SELECT ticker, date, open, high, low, close, atr_14, rsi_14, coalesce(rsi2_state, '') rsi2, cci_20,
                              row_number() OVER (PARTITION BY ticker, date ORDER BY {UNIVERSE_PRIORITY_SQL}) rn
                       FROM bars WHERE universe <> 'index' AND date >= current_date - INTERVAL 60 DAY),
            q AS (SELECT *, row_number() OVER (PARTITION BY ticker ORDER BY date DESC) rk FROM r WHERE rn = 1)
            SELECT ticker, CAST(date AS VARCHAR) d, open, high, low, close, atr_14, rsi_14, rsi2, cci_20
            FROM q WHERE rk <= 25 ORDER BY ticker, date""").fetchdf()
    finally:
        con.close()
    m = {}
    for t, g in df.groupby("ticker", sort=False):
        st = tp.location_codes(g.high.to_numpy(), g.low.to_numpy(), g.close.to_numpy())
        x = g.iloc[-1]
        bar = {"o": x.open, "h": x.high, "l": x.low, "c": x.close, "pc": g.close.iloc[-2] if len(g) > 1 else None,
               "atr": x.atr_14, "rsi": x.rsi_14, "rsi2": x.rsi2, "cci": x.cci_20}
        m[str(t).upper()] = (str(g.d.iloc[-1])[:10], int(st[-1]), bar)
    _LOC.update(key=key, map=m)
    return m


_MTF: dict = {"key": None, "map": {}}


def latest_intraday_map() -> dict:
    """{(TICKER, 'YYYY-MM-DD'): {rsi_last_1h, green_last_1h, rsi_min_1h, rev_1h, rsi_last_4h, …}} for the
    last few sessions of the 1H / 4H DBs — TURN%+ F5 inputs (turn_pct.INTRADAY_DAY_SQL), cached on mtime."""
    import duckdb
    import turn_pct as tp
    from studio.db import tf_db_path
    paths = {tf: tf_db_path(tf) for tf in ("1h", "4h")}
    try:
        key = tuple(os.path.getmtime(p) for p in paths.values())
    except OSError:
        return {}
    if _MTF["key"] == key:
        return _MTF["map"]
    m: dict = {}
    for tf, p in paths.items():
        con = duckdb.connect(p, read_only=True)
        try:
            df = con.execute(tp.INTRADAY_DAY_SQL.format(where="date >= current_date - INTERVAL 20 DAY")).fetchdf()
        finally:
            con.close()
        for r in df.itertuples(index=False):
            e = m.setdefault((str(r.ticker).upper(), r.d[:10]), {})
            e.update({f"rsi_last_{tf}": r.rsi_last, f"green_last_{tf}": r.green_last,
                      f"rsi_min_{tf}": r.rsi_min, f"rev_{tf}": r.rev})
    _MTF.update(key=key, map=m)
    return m


def attach(results: list) -> list:
    """Add vol_open_x / vol_close_x / vol_mid_x / vol15_date to screener rows — only when the 15m
    session is the row's own bar date (scan_date), so a ticker whose 15m feed lags never shows
    yesterday's numbers as today's."""
    try:
        vm = latest_vol15_map()
    except Exception:
        log.debug("vol15_latest unavailable", exc_info=True)
        return results
    if not vm:
        return results
    for r in results:
        v = vm.get((r.get("ticker") or "").upper())
        if not v:
            continue
        sd = str(r.get("scan_date") or r.get("date") or "")[:10]
        if sd and sd != v["date"]:
            continue
        r["vol_open_x"], r["vol_close_x"], r["vol_mid_x"] = v["o"], v["c"], v["m"]
        r["vol_close_rel"] = v["crel"]
        r["vol_open_qrel"], r["vol_mid_qrel"] = v.get("oqrel"), v.get("mqrel")
        r["vol15_date"] = v["date"]
    # 🔄 TURN% for the latest bar (same turn_pct module as the Superchart)
    try:
        import numpy as np
        import turn_pct as tp
        loc = latest_location_map(); imap = latest_intraday_map(); hit = []
        for r in results:
            t = (r.get("ticker") or "").upper(); v = vm.get(t); lc = loc.get(t)
            if not v or not lc or r.get("vol15_date") != v["date"] or lc[0] != v["date"]:
                continue
            hit.append((r, v["raw"], lc[1], lc[2], imap.get((t, v["date"]), {})))
        # SPEED (2026-12-30): one call over all rows — the model functions take one value per bar; calling them once per row
        # built a one-row DataFrame 3,400 times (8 s of every Ultra scan). Same functions, same numbers.
        if hit:
            raw = np.array([[np.nan if x is None else float(x) for x in h[1]] for h in hit], float)
            st = np.array([h[2] for h in hit]); state = tp.state_codes(*raw.T)
            pct, base, mult = tp.turn_pct(st, state)
            # 🔄+ TURN%+ (TURN_BOOST_V1) — + bar anatomy, RSI/CCI and the 1H/4H state of the same session
            pp = px = None
            try:
                b = lambda k: [h[3][k] for h in hit]
                g = lambda k: [h[4].get(k) for h in hit]
                F = tp.plus_features(b("o"), b("h"), b("l"), b("c"), b("pc"), b("atr"), b("rsi"), [x or "" for x in b("rsi2")],
                                     b("cci"), g("rsi_last_1h"), g("rsi_last_4h"), g("rsi_min_1h"), g("rev_1h"), g("rev_4h"),
                                     g("green_last_1h"))
                pp, px = tp.turn_plus(st, tp.turn_p(st, state)[0], F)
            except Exception:
                log.debug("turn_plus attach skipped", exc_info=True)
            for i, h in enumerate(hit):
                if pct[i] == pct[i]:
                    r = h[0]
                    r["turn_pct"], r["turn_base"], r["turn_x"] = int(pct[i]), int(base[i]), float(mult[i])
                    if pp is not None and pp[i] == pp[i]:
                        r["turn_plus"], r["turn_plus_x"] = int(pp[i]), float(px[i])
    except Exception:
        log.debug("turn_pct attach skipped", exc_info=True)
    return results
