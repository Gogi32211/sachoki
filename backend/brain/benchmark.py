"""brain/benchmark.py — 📏 managed-SPY yardstick for the Brain panel (2026-11-29, user "ki, 1 gaakete").

VOLTGT_SPY_V1 (seal e49fe7a5f507aa90): SPY held at w_t = min(1, 16 % / trailing 20-day realised vol, decided on the close of t−1),
the rest in cash at 0 %; 2 bp per unit of turnover. H2 SUPPORTED (max drawdown 14 pp smaller than the same average exposure in
2004-12 and 2013-21); H1 Sharpe +0.14 / +0.15 just short of its bound. It is the benchmark every account must beat.
Price closes only (no dividends), the same basis as the panel's plain SPY line. Read-only on the app DB.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

TARGET, LOOK, COST = 0.16, 20, 0.0002


def _spy_closes() -> pd.Series:
    import duckdb
    from studio.paths import ANALYTICS_DB
    con = duckdb.connect(ANALYTICS_DB, read_only=True)
    try:
        df = con.execute("select cast(date as varchar)[:10] d, any_value(close) c from bars where ticker = 'SPY' group by 1 order by 1").fetchdf()
    finally:
        con.close()
    return df.set_index("d").c.astype(float)


TBILL = "/Volumes/QUANT_RESEARCH/source_data/treasury/tbill_13w_daily.parquet"
LEV_CAP, BORROW = 1.5, 0.01          # LEVER_VT_V1 H1 (seal fc8ab136dab70d14, WEAK; user ✅ panel line 2026-12-18)


def _rf(index) -> pd.Series:
    """daily T-bill rate on `index` (13-week, forward-filled; 4 %/yr when the SSD file is missing)."""
    try:
        t = pd.read_parquet(TBILL).set_index("d").y13
        y = t.reindex(t.index.union(index)).sort_index().ffill().reindex(index).fillna(4.0)
    except Exception:
        y = pd.Series(4.0, index=index)
    return (1 + y / 100) ** (1 / 252) - 1


def managed_curve(dates: list, anchor: str, start_value: float = 10_000.0, cap: float = 1.0) -> dict:
    """{date: value} of the managed SPY, = start_value on `anchor`; only dates >= anchor are returned.
    cap 1.0 = VOLTGT_SPY_V1 (cash 0 %). cap > 1 = LEVER_VT_V1: the part above 100 % pays T-bill + 1 %/yr (cash still 0 %,
    price-only — the same basis as the other panel lines)."""
    s = _spy_closes()
    r = s.pct_change()
    w = (TARGET / (r.rolling(LOOK, min_periods=LOOK).std() * np.sqrt(252))).clip(upper=cap).shift(1).fillna(1.0)
    m = w * r - COST * w.diff().abs().fillna(0.0)
    if cap > 1.0:
        m = m - (w - 1).clip(lower=0) * (_rf(m.index) + BORROW / 252)
    m = m[m.index > anchor]
    v = (1 + m).cumprod() * start_value
    v[anchor] = start_value
    v = v.sort_index()
    out = {}
    for d in dates:
        if d < anchor:
            continue
        x = v[v.index <= d]
        if len(x):
            out[d] = round(float(x.iloc[-1]), 2)
    return out


def current_weight(cap: float = 1.0) -> float:
    s = _spy_closes(); r = s.pct_change()
    sig = float(r.iloc[-LOOK:].std() * np.sqrt(252))
    return round(min(cap, TARGET / sig), 3) if sig > 0 else 1.0
