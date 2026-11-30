"""ZONE_BREAK_VETO_FWD_V1 — FROZEN HV-zone breakout detector + veto flags (sha256 asserted by read.py; shared by node N6.5).
Zone = [low, high] of a trigger bar j with volume >= 3 x avg_vol_20d within the last 120 bars of the same chain; every close in (j, i) <= high[j]
and i - j >= 6; breakout = close[i] > high[j] (most recent qualifying j). Flags (cuts frozen from ZONE_BREAK_FEATURES_V1 MINE 2004-12):
WIDE = (high[j] - low[j]) / close[j] > 11.48 % · PRICE = close[i] >= 89 · EXT = close[i] / high[j] - 1 > 2.71 %."""
import os, sys
import numpy as np, pandas as pd
from numba import njit
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "backend"))
from analytics import paths
from analytics.engine import Store
WIDE_PCT, PRICE_MIN, EXT_PCT = 11.48, 89.0, 2.71


@njit(cache=False)
def _detect(h, c, v, av, tid, LB, MINGAP, VX, lo_i, hi_i):
    n = len(c); zj = np.full(n, -1, np.int64)
    for i in range(max(lo_i, 1), min(hi_i + 1, n)):
        lo = max(i - LB, 0)
        while lo < i and tid[lo] != tid[i]: lo += 1
        runmax = -1e300
        for j in range(i - 1, lo - 1, -1):
            if i - j >= MINGAP and av[j] > 0 and v[j] >= VX * av[j] and runmax <= h[j] and c[i] > h[j]:
                zj[i] = j; break
            if c[j] > runmax: runmax = c[j]
    return zj


def events(st, lo, hi):
    """breakout events with fire day in [lo, hi] → DataFrame(row, sym, d, top, width_pct, dist_pct, close, WIDE, PRICE, EXT, VETO)."""
    B = pd.read_parquet(paths.BARS, columns=["sym", "d", "high", "low", "close", "volume", "avg_vol_20d"])
    h, l, c, v, av = (B[k].to_numpy(float) for k in ("high", "low", "close", "volume", "avg_vol_20d"))
    days = np.asarray(st.days); dlo, dhi = np.searchsorted(days, lo), np.searchsorted(days, hi, side="right") - 1
    day = np.asarray(st.day); rows = np.flatnonzero((day >= dlo) & (day <= dhi))
    if not len(rows): return pd.DataFrame()
    zj = _detect(h, c, v, av, np.asarray(st.tid), 120, 6, 3.0, int(rows.min()), int(rows.max()))
    ev = rows[zj[rows] >= 0]; j = zj[ev]
    E = pd.DataFrame({"row": ev, "sym": B.sym.to_numpy()[ev], "d": B.d.astype(str).to_numpy()[ev], "top": h[j],
                      "width_pct": (h[j] - l[j]) / c[j] * 100, "dist_pct": (c[ev] / h[j] - 1) * 100, "close": c[ev]})
    E["WIDE"] = E.width_pct > WIDE_PCT; E["PRICE"] = E.close >= PRICE_MIN; E["EXT"] = E.dist_pct > EXT_PCT
    E["VETO"] = E.WIDE | E.PRICE | E.EXT
    return E
