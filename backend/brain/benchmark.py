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


def managed_curve(dates: list, anchor: str, start_value: float = 10_000.0) -> dict:
    """{date: value} of the managed SPY, = start_value on `anchor`; only dates >= anchor are returned."""
    s = _spy_closes()
    r = s.pct_change()
    w = (TARGET / (r.rolling(LOOK, min_periods=LOOK).std() * np.sqrt(252))).clip(upper=1.0).shift(1).fillna(1.0)
    m = w * r - COST * w.diff().abs().fillna(0.0)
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


def current_weight() -> float:
    s = _spy_closes(); r = s.pct_change()
    sig = float(r.iloc[-LOOK:].std() * np.sqrt(252))
    return round(min(1.0, TARGET / sig), 3) if sig > 0 else 1.0
