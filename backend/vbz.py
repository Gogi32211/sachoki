"""⛰ VBZ — volume-peak body ZONE state per bar (DESCRIPTIVE display layer, 2026-10-22, user "samive gaakete").

Port of pine/261021_VBB_RETEST.pine (v11) defaults: a zone opens on a VB or B TZ_WLNBB-bucket bar
(VB: vol >= 2*SMA20 + 1*sigma20 · B: vol >= SMA20 + sigma20, population sigma) that is also the 20-bar
volume high; zone = [min(o,c), max(o,c)] of that bar; life 90 bars; a new zone within 5 bars supersedes
the previous one; side = last close OUTSIDE the zone (+1 above / -1 below), closes inside keep the side.
Per bar we report the state vs the MOST RECENT live zone: 'A' above · 'I' inside · 'B' below, the zone's
top/bot, and a flip mark when the side changed on this bar ('↑' / '↓'; the first exit counts too).

VBB_RETEST_V1 (sealed, 0/8): neither the retests nor the flips carry an edge and the short side loses —
this is a context token for the chart/CSV, never a score, edge or veto input.
"""
from __future__ import annotations
import numpy as np
from numba import njit

LIFE, SUPERSEDE, PEAK = 90, 5, 20


@njit(cache=True)
def _run(o, h, l, c, v, state, flip, ztop, zbot):
    n = len(c)
    top = np.nan; bot = np.nan; born = -1; side = 0; alive = False
    for t in range(PEAK - 1, n):
        w = v[t - PEAK + 1:t + 1]; mid = w.mean(); sd = w.std()
        isVB = v[t] >= 2 * mid + sd; isB = v[t] >= mid + sd
        isPeak = v[t] >= w.max()
        # 1) state of this bar vs the live zone (side BEFORE this bar's own zone opening)
        if alive and t - born > LIFE:
            alive = False
        if alive:
            sb = side
            ns = 1 if c[t] > top else (-1 if c[t] < bot else sb)
            if sb == 0 and ns != 0:
                flip[t] = ns                # first exit counts (Pine v10)
            elif sb != 0 and ns != 0 and ns != sb:
                flip[t] = ns
            side = ns
            state[t] = 1 if c[t] > top else (-1 if c[t] < bot else 2)   # 1 A · -1 B · 2 I
            ztop[t] = top; zbot[t] = bot
        # 2) a new peak bucket bar opens a zone (supersede: replaces one born <= 5 bars ago)
        if (isVB or isB) and isPeak and t >= PEAK:
            if alive and t - born <= SUPERSEDE:
                pass                          # superseded: just replace below
            top = max(o[t], c[t]); bot = min(o[t], c[t]); born = t; side = 0; alive = True
            state[t] = 2; ztop[t] = top; zbot[t] = bot; flip[t] = 0


def compute(o, h, l, c, v):
    n = len(c); state = np.zeros(n, np.int8); flip = np.zeros(n, np.int8); zt = np.full(n, np.nan); zb = np.full(n, np.nan)
    if n >= PEAK + 1:
        _run(np.asarray(o, float), np.asarray(h, float), np.asarray(l, float), np.asarray(c, float), np.asarray(v, float), state, flip, zt, zb)
    return state, flip, zt, zb


_ST = {1: "A", -1: "B", 2: "I"}
_FL = {1: "↑", -1: "↓"}


def attach_bars(result: list, ticker: str) -> None:
    """Add vbz_state / vbz_flip / vbz_top / vbz_bot to every bar dict of api_bar_signals (1d), from the ticker's full history."""
    import os, duckdb
    db = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "studio_analytics.duckdb")
    con = duckdb.connect(db, read_only=True)
    try:
        from studio.fill_paths import bars_con; con = bars_con(con, ticker)
        df = con.execute("""WITH r AS (SELECT date, open, high, low, close, volume, row_number() OVER (PARTITION BY ticker, date ORDER BY universe) rn
            FROM bars WHERE ticker = ?) SELECT date, open, high, low, close, volume FROM r WHERE rn = 1 ORDER BY date""", [ticker.upper()]).fetchdf()
    finally:
        con.close()
    if len(df) < PEAK + 1:
        return
    st, fl, zt, zb = compute(df.open.to_numpy(), df.high.to_numpy(), df.low.to_numpy(), df.close.to_numpy(), df.volume.to_numpy())
    m = {str(d)[:10]: (int(s), int(f), float(t), float(b)) for d, s, f, t, b in zip(df.date, st, fl, zt, zb)}
    for bar in result:
        r = m.get(str(bar.get("date"))[:10])
        if not r or r[0] == 0:
            continue
        bar["vbz_state"] = _ST.get(r[0], "")
        bar["vbz_flip"] = _FL.get(r[1], "")
        bar["vbz_top"] = round(r[2], 4) if r[2] == r[2] else None
        bar["vbz_bot"] = round(r[3], 4) if r[3] == r[3] else None
