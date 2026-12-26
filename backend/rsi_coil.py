"""〰 RSI coil + 🌊 1H washout — Superchart display chip (2026-11-12, user "ki, chipad gaakete"). Display only, causal.

1D signal (RSI_COIL_RETEST_V1 'main', research_out/rsi_coil_retest_v1), on the ticker's full daily history (app DB rsi_14, Wilder 14):
  RSI[t] > 50 and RSI[t-1] <= 50, and over t-20..t-1: every RSI within [35, 70] (the coil), a bar with RSI >= 55 (first push)
  followed later by a bar with RSI < 50 (the retest).
1H washout (F6 of RSI_COIL_MTF_V1): min 1H RSI14 (app 1H DB) over the 1D retest days = the day after the LAST 1D bar with RSI >= 55
  in t-20..t-1, through t-1. 🌊 = that minimum < 25.
What the studies say (Book60, market excess):
  the 1D signal alone +0.14 (WEAK; Fama-MacBeth with 9 factors ≈ 0);
  🌊 vs no 🌊: +0.35 (2004-12) / +0.30 (2013-21) / +0.29 (2022-26 HOLDOUT, NULL by the sealed bar — block bound −0.11, underpowered);
  20-25 was the steadiest band, < 15 did not pay. A hint, not a confirmed filter.
4H washout (RSI_COIL_4H_V1, 2026-11-12): min 4H RSI14 over the same days < 35.5 (fixed by share): Δ +0.37 / +0.27 (SUPPORTED) but
  2022-26 +0.00; BOTH washed (1H < 25 and 4H < 35.5) +0.41 / +0.40 / +0.39 in all three periods (descriptive, the steadiest cell).
  4H source: app studio_4h.duckdb (bins 09:30 / 13:30 ET = the hist store), else the 1m-built cache massive/bars_from_1m/4h.
Bar fields: rc = True on a 1D signal bar · rc_h1 / rc_h4 = the 1H / 4H minimum (None if no data) · rc_wash = rc_h1 < 25 ·
  rc_wash4 = rc_h4 < 35.5.  Ultra: latest_map() / attach_latest() — the newest signal of the last 5 sessions per ticker."""
import os
import numpy as np
import pandas as pd

_DATA = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")
_D1, _H1, _H4 = (os.path.join(_DATA, f) for f in ("studio_analytics.duckdb", "studio_1h.duckdb", "studio_4h.duckdb"))
_C4 = "/Volumes/QUANT_RESEARCH/source_data/massive/bars_from_1m/4h"
LO, HI, N, PUSH = 35.0, 70.0, 20, 55.0
W1, W4 = 25.0, 35.5


def signals(rsi):
    """[(t, last_push_index)] for the 1D coil-retest signal bars."""
    r = np.asarray(rsi, float); out = []
    for t in range(N + 1, len(r)):
        if not (r[t] > 50 and r[t - 1] <= 50):
            continue
        w = r[t - N:t]
        if not np.isfinite(w).all() or w.min() < LO or w.max() > HI:
            continue
        seen = False; pp = False; lp = -1
        for j in range(t - N, t):
            if r[j] >= PUSH:
                seen = True; lp = j
            elif seen and r[j] < 50:
                pp = True
        if pp:
            out.append((t, lp))
    return out


def compute(ticker: str) -> dict:
    """{YYYY-MM-DD: {rc, rc_h1, rc_wash}} for every signal bar of the ticker's daily history."""
    import duckdb
    from studio.db import UNIVERSE_PRIORITY_SQL as _UPS
    tk = ticker.upper()
    con = duckdb.connect(_D1, read_only=True)
    try:
        from studio.fill_paths import bars_con; con = bars_con(con, tk)
        df = con.execute(f"""SELECT CAST(date AS VARCHAR)[:10] d, rsi_14 FROM bars WHERE ticker = ? AND universe <> 'index'
                            QUALIFY row_number() OVER (PARTITION BY date ORDER BY {_UPS}) = 1 ORDER BY date""", [tk]).fetchdf()
    finally:
        con.close()
    if len(df) < N + 2:
        return {}
    d = df.d.to_numpy(); sig = signals(df.rsi_14.to_numpy(float))
    if not sig:
        return {}
    first = d[min(lp for _, lp in sig) + 1]
    h1 = _daymin(_H1, [tk], first).get(tk, pd.Series(dtype=float))
    h4 = _daymin(_H4, [tk], first).get(tk) if os.path.exists(_H4) else None
    if h4 is None or not len(h4):
        h4 = _cache4(tk, first)
    out = {}
    for t, lp in sig:
        m1, m4 = _spanmin(h1, d[lp + 1], d[t - 1]), _spanmin(h4, d[lp + 1], d[t - 1])
        out[d[t]] = {"rc": True, "rc_h1": m1, "rc_h4": m4, "rc_wash": bool(m1 is not None and m1 < W1), "rc_wash4": bool(m4 is not None and m4 < W4)}
    return out


def _daymin(path, tickers, first) -> dict:
    """{ticker: Series(day → min rsi_14)} from an app intraday DB (read-only), one row per bar (universe dedup)."""
    if not os.path.exists(path) or not tickers:
        return {}
    import duckdb
    c = duckdb.connect(path, read_only=True)
    try:
        h = c.execute("""SELECT ticker, CAST(date AS VARCHAR)[:10] d, min(rsi_14) m FROM
                           (SELECT ticker, date, rsi_14 FROM bars WHERE ticker IN (SELECT unnest(?)) AND date >= CAST(? AS DATE)
                            QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1)
                         GROUP BY 1, 2 ORDER BY 1, 2""", [list(tickers), first]).fetchdf()
    finally:
        c.close()
    return {t: pd.Series(g.m.to_numpy(float), index=g.d.to_numpy()) for t, g in h.groupby("ticker")}


def _cache4(tk, first):
    p = os.path.join(_C4, f"{tk}.parquet")
    if not os.path.exists(p):
        return pd.Series(dtype=float)
    x = pd.read_parquet(p, columns=["day", "rsi14"]); x = x[x.day >= first]
    return x.groupby("day").rsi14.min()


def _spanmin(s, lo, hi):
    if s is None or not len(s):
        return None
    v = s[(s.index >= lo) & (s.index <= hi)].to_numpy(float)
    return round(float(np.nanmin(v)), 1) if len(v) and np.isfinite(v).any() else None


def attach_bars(result: list, ticker: str, tf: str = "1d") -> None:
    if not result or not ticker or str(tf).lower() not in ("1d", "d", "1day", "day"):
        return
    m = compute(ticker)
    if not m:
        return
    for b in result:
        v = m.get(str(b.get("date"))[:10])
        if v:
            b.update(v)


_LATEST: list = [0.0, None, {}]


def latest_map(days: int = 5, ttl: int = 1800) -> dict:
    """{ticker: {rc_date, rc_age (sessions back, 0 = latest DB day), rc_h1, rc_h4, rc_wash, rc_wash4}} — the newest 1D coil-retest signal
    of the last `days` sessions, whole 1D universe (app DB), cached `ttl` s and per DB mtime. No fork, no subprocess."""
    import time
    import duckdb
    mt = os.path.getmtime(_D1) if os.path.exists(_D1) else 0
    if _LATEST[2] is not None and _LATEST[1] == mt and time.time() - _LATEST[0] < ttl and _LATEST[2]:
        return _LATEST[2]
    from studio.db import UNIVERSE_PRIORITY_SQL as _UPS
    con = duckdb.connect(_D1, read_only=True)
    try:
        cal = [r[0] for r in con.execute("SELECT DISTINCT CAST(date AS VARCHAR)[:10] FROM bars WHERE universe='sp500' ORDER BY 1 DESC LIMIT ?", [N + days + 2]).fetchall()]
        lo = cal[-1]
        df = con.execute(f"""SELECT ticker, CAST(date AS VARCHAR)[:10] d, rsi_14 FROM bars WHERE universe <> 'index' AND date >= CAST(? AS DATE)
                            QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY {_UPS}) = 1 ORDER BY ticker, date""", [lo]).fetchdf()
    finally:
        con.close()
    recent = set(sorted(cal)[-days:]); top = max(cal)
    hits = {}
    for tk, g in df.groupby("ticker", sort=False):
        d = g.d.to_numpy(); sig = [(t, lp) for t, lp in signals(g.rsi_14.to_numpy(float)) if d[t] in recent]
        if sig:
            t, lp = sig[-1]; hits[tk] = (d[t], d[lp + 1], d[t - 1])
    out = {}
    if hits:
        first = min(v[1] for v in hits.values())
        m1 = _daymin(_H1, list(hits), first); m4 = _daymin(_H4, list(hits), first)
        cal_s = sorted(cal)
        for tk, (dt, a, b) in hits.items():
            h4 = m4.get(tk)
            if h4 is None or not len(h4):
                h4 = _cache4(tk, first)
            v1, v4 = _spanmin(m1.get(tk), a, b), _spanmin(h4, a, b)
            out[tk] = {"rc_date": dt, "rc_age": len(cal_s) - 1 - cal_s.index(dt) if dt in cal_s else None, "rc_h1": v1, "rc_h4": v4,
                       "rc_wash": bool(v1 is not None and v1 < W1), "rc_wash4": bool(v4 is not None and v4 < W4)}
    _LATEST[0], _LATEST[1], _LATEST[2] = time.time(), mt, out
    return out


def attach_latest(results: list) -> list:
    """Ultra rows: rc_* of the ticker's newest coil-retest signal in the last 5 sessions (rc_age = sessions back)."""
    m = latest_map()
    for r in results:
        v = m.get((r.get("ticker") or "").upper())
        if v:
            r.update(v)
    return results
