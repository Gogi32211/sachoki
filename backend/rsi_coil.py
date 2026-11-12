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
Bar fields: rc = True on a 1D signal bar · rc_h1 = that 1H minimum (None if no 1H data) · rc_wash = rc_h1 < 25."""
import os
import numpy as np
import pandas as pd

_DATA = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data")
_D1, _H1 = os.path.join(_DATA, "studio_analytics.duckdb"), os.path.join(_DATA, "studio_1h.duckdb")
LO, HI, N, PUSH = 35.0, 70.0, 20, 55.0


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
    h1 = pd.Series(dtype=float)
    if os.path.exists(_H1):
        c2 = duckdb.connect(_H1, read_only=True)
        try:
            h = c2.execute("""SELECT CAST(date AS VARCHAR)[:10] d, min(rsi_14) m FROM
                                (SELECT date, rsi_14 FROM bars WHERE ticker = ? AND date >= CAST(? AS DATE)
                                 QUALIFY row_number() OVER (PARTITION BY date ORDER BY universe) = 1)
                              GROUP BY 1 ORDER BY 1""", [tk, first]).fetchdf()
        finally:
            c2.close()
        h1 = pd.Series(h.m.to_numpy(float), index=h.d.to_numpy())
    out = {}
    for t, lp in sig:
        span = h1[(h1.index >= d[lp + 1]) & (h1.index <= d[t - 1])] if len(h1) else h1
        m = float(span.min()) if len(span) and np.isfinite(span.to_numpy()).any() else None
        out[d[t]] = {"rc": True, "rc_h1": None if m is None else round(m, 1), "rc_wash": bool(m is not None and m < 25)}
    return out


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
