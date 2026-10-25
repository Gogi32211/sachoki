"""⚡ / 🌱 run speed (HUMP_V1, 2026-10-24): how many days a rising run needed to reach +30 %.

Velocity v(t) = slope at the last bar of a least-squares quadratic of log close over the last 20 daily bars. A run is
a maximal stretch of consecutive bars with v > 0; on the FIRST close of a run that is >= +30 % above the run's first
close the bar carries run30_days = days since the run began (inclusive). One mark per run, known at that close.

HUMP_V1 (sealed 7cf3f176735c039e, VERIFY 2024-26, one row per run, book exit vs ATR-matched control):
  ≤ 10 days (⚡ explosion)  −5.83 pp vs ≥ 17 days, every year; back below the run start within 120 sessions 67 % vs 31 %
  2-4 days −9.0 pp / 77 % round trip · 18-24 days +3.3..+3.5 / 33 %
DISPLAY ONLY (user 2026-10-24: no veto). The forward read EXPLOSION_FWD_V1 (≥ 2027-10-01) decides anything more.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

N = 20
FAST_MAX, SLOW_MIN = 10, 17          # HUMP_V1 MINE terciles


def run30_days(close) -> np.ndarray:
    """→ array (same length) with the days-to-+30 % on each run's first +30 % close, NaN elsewhere."""
    c = np.asarray(close, float); n = len(c)
    out = np.full(n, np.nan)
    if n < N + 1:
        return out
    y = np.log(np.where(c > 0, c, np.nan))
    i = np.arange(N, dtype=float)
    Q, R = np.linalg.qr(np.vstack([np.ones(N), i, i * i]).T)
    yy = np.nan_to_num(y)
    p = [np.convolve(yy, Q[::-1, k], "full")[:n] for k in range(3)]
    b2 = p[2] / R[2, 2]; b1 = (p[1] - R[1, 2] * b2) / R[1, 1]
    v = b1 + 2 * b2 * (N - 1)
    bad = np.convolve(np.isnan(y).astype(float), np.ones(N), "full")[:n] > 0
    v[:N - 1] = np.nan; v[bad] = np.nan
    th = np.log(1.3); s = -1; done = False
    for t in range(n):
        if np.isfinite(v[t]) and v[t] > 0:
            if s < 0:
                s = t; done = False
            if not done and np.isfinite(y[t]) and y[t] - y[s] >= th:
                out[t] = t - s + 1; done = True
        else:
            s = -1; done = False
    return out


def pinned(close, atr) -> np.ndarray:
    """📌 PINNED (PINNED_NOTE_V1 / PINNED_FWD_V1, 2026-10-25): known at the close — the last 20 closes span <= 3 % of the
    close AND ATR14 <= 1.5 % of the close. Typical of a deal-pending stock pinned to its takeover price (GTLS, K, EA, DBRG):
    Edge fires on such bars lost −3.8 / −3.5 pp (MINE / VERIFY). Post-hoc proxy, forward read >= 2027-10-01."""
    c = pd.Series(np.asarray(close, dtype=float)); a = pd.Series(np.asarray([x if x is not None else np.nan for x in atr], dtype=float))
    rng20 = (c.rolling(20).max() - c.rolling(20).min()) / c
    return ((rng20 <= 0.03) & (a / c <= 0.015)).to_numpy()


def attach_bars(result: list, ticker: str) -> None:
    """Adds run30_days to the bars of /api/bar_signals (tf=1d), from the DB's own daily closes."""
    import duckdb
    from studio.paths import ANALYTICS_DB
    from studio.db import UNIVERSE_PRIORITY_SQL as U
    c = duckdb.connect(ANALYTICS_DB, read_only=True)
    try:
        rows = c.execute(f"""SELECT CAST(date AS VARCHAR)[:10] d, close, atr_14 FROM bars WHERE ticker = ? AND universe <> 'index'
                             QUALIFY row_number() OVER (PARTITION BY date ORDER BY {U}) = 1 ORDER BY date""",
                         [ticker.upper()]).fetchall()
    finally:
        c.close()
    if not rows:
        return
    days = run30_days([r[1] for r in rows])
    m = {r[0]: int(d) for r, d in zip(rows, days) if d == d}
    pin = pinned([r[1] for r in rows], [r[2] for r in rows])
    pm = {r[0] for r, p in zip(rows, pin) if p}
    for b in result:
        dd = str(b.get("date"))[:10]
        d = m.get(dd)
        if d is not None:
            b["run30_days"] = d
        if dd in pm:
            b["pinned"] = 1
