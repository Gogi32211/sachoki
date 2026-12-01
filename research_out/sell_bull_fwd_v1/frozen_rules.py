"""FROZEN copy (2026-12-01, sealed with SELL_BULL_FWD_V1) of the SELL / BULL rules in backend/rita.py (git blob 7432d3a1).
The forward read uses THIS file so a later change to rita.py cannot move the test."""
import numpy as np
import pandas as pd

SELL_ATRP, SELL_RET20, SELL_E50 = 0.04695691949027465, 0.086, 2.3499
BULL_KEYS = frozenset({"lead_lag", "lead_g3", "uf_edge_atm", "uf_dr_z2g", "uf_edge_t3rs"})


def _ema(x, n):
    return pd.Series(x, dtype=float).ewm(span=n, adjust=False).mean().to_numpy()


def _rma(x, n):
    """Pine ta.rma: seeded with the SMA of the first n values, then alpha = 1/n."""
    out = np.full(len(x), np.nan)
    if len(x) < n:
        return out
    out[n - 1] = np.nanmean(x[:n])
    for i in range(n, len(x)):
        out[i] = out[i - 1] + (x[i] - out[i - 1]) / n
    return out


def v4_keys_for(tickers, path=None) -> dict:
    """{ticker: {date: set(v4 keys)}} from data/v4_signals.parquet (2021-05+, nightly). Own duckdb connection, read-only."""
    import os
    import duckdb
    path = path or os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "v4_signals.parquet")
    out: dict = {}
    if not tickers or not os.path.exists(path):
        return out
    ph = ", ".join("?" * len(tickers))
    with duckdb.connect() as cc:
        rows = cc.execute(f"SELECT ticker, date, v4_keys FROM '{path}' WHERE ticker IN ({ph}) AND v4_keys IS NOT NULL",
                          [t.upper() for t in tickers]).fetchall()
    for t, d, k in rows:
        ks = set((k or "").split()) & BULL_KEYS
        if ks:
            out.setdefault(t, {})[str(d)[:10]] = ks
    return out


def script_s(o, h, l, c, v4keys=None):
    """SELL — extended P89 / EMA200 cross-up; BULL — the same events with a V4 base/absorption booster in t-5..t
    (see CODES_S notes). Causal: everything from bars ≤ t. v4keys: per-day sets of V4 keys (or None → no BULL)."""
    n = len(c); out = [[] for _ in range(n)]
    if n < 220:
        return out
    pc = np.r_[np.nan, c[:-1]]
    tr = np.fmax(h - l, np.fmax(np.abs(h - pc), np.abs(l - pc))); tr[0] = h[0] - l[0]
    atr = _rma(tr, 14)
    d = np.r_[0.0, np.diff(c)]
    up, dn = _rma(np.clip(d, 0, None)[1:], 14), _rma(np.clip(-d, 0, None)[1:], 14)
    with np.errstate(divide="ignore", invalid="ignore"):
        rsi = np.r_[np.nan, np.where(dn == 0, 100.0, 100 - 100 / (1 + up / dn))]
    e50, e89, e200 = _ema(c, 50), _ema(c, 89), _ema(c, 200)
    c20 = np.r_[np.full(20, np.nan), c[:-20]]
    with np.errstate(divide="ignore", invalid="ignore"):
        marks = ((rsi > 70).astype(int) + (atr / c >= SELL_ATRP) + (c / c20 - 1 >= SELL_RET20)
                 + ((c - e50) / atr >= SELL_E50))
    p89 = (o < e89) & (c > e89)
    x200 = (c > e200) & (pc <= np.r_[np.nan, e200[:-1]])
    sell = (p89 & ((rsi > 70) | (marks >= 3))) | (x200 & (marks >= 3))
    sell[:220] = False
    for i in np.flatnonzero(sell):
        out[i] = ["SELL"]
    if v4keys is not None and len(v4keys) == n:
        boost = np.array([bool(k and (k & BULL_KEYS)) for k in v4keys])
        win = boost.copy()
        for k in range(1, 6):
            win[k:] |= boost[:-k]
        bull = (p89 | x200) & win
        bull[:220] = False
        for i in np.flatnonzero(bull):
            out[i] = out[i] + ["BULL"]
    return out


def events(o, h, l, c):
    """The base events of script_s: P89 (open < EMA89 < close) or EMA200 cross-up; False before bar 220. Same formulas."""
    n = len(c); ev = np.zeros(n, bool)
    if n < 220:
        return ev
    pc = np.r_[np.nan, c[:-1]]
    e89, e200 = _ema(c, 89), _ema(c, 200)
    ev = ((o < e89) & (c > e89)) | ((c > e200) & (pc <= np.r_[np.nan, e200[:-1]]))
    ev[:220] = False
    return ev
