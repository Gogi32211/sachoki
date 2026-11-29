"""ROWS_A_HIST warm-up for the prod era (2026-11-29).

The app DB starts 2021-03/05 for almost every ticker, so long-memory rows (📦 BOX, 🏛 TR, 89↺, 〰 FURIE, 🏆 RS დღე) were still
warming up in 2021 H2 - 2022 (BOX U⅓ 0.6 % / 2.6 % of rows vs 6-10 % from 2023; RS 🏆61+ 0.03 % in 2021 H2). prepend() puts up to
YEARS years of the analytics-lake stitched bars (20-year DB ≤ 2021) in front of each ticker's first app bar, so the computation is
warm when the prod window (≥ 2021-07-01) starts. Outputs are still cut to the prod window, so only the warm-up changes.

Guards: the lake row must exist on the app's first date (same series id for every prepended bar), the last prepended bar must be
≤ 10 calendar days before it, and prices are rescaled by app close / lake close on that date (47 of 2,854 tickers have a
different basis, e.g. RCON ×200); volume by the inverse. Tickers failing a guard are left as they are (cold start, as before).
"""
import numpy as np
import pandas as pd

LAKE = "/Volumes/QUANT_RESEARCH/source_data/analytics_lake/bars_1d.parquet"
PX = {"o": "open", "h": "high", "l": "low", "c": "close"}
YEARS = 3


def prepend(A: pd.DataFrame, years: int = YEARS) -> pd.DataFrame:
    """A: app bars (ticker, d 'YYYY-MM-DD', and any of o/h/l/c/v/...), sorted by ticker, d. Returns A with warm-up rows in front."""
    if A.empty or "c" not in A.columns:
        return A
    f = A.groupby("ticker", sort=False).agg(d0=("d", "first"), c0=("c", "first"))
    lo = (pd.Timestamp(f.d0.min()) - pd.DateOffset(years=years)).strftime("%Y-%m-%d")
    L = pd.read_parquet(LAKE, columns=["ticker", "d", "open", "high", "low", "close", "volume", "series"],
                        filters=[("ticker", "in", f.index.tolist()), ("d", ">=", lo), ("d", "<=", f.d0.max())])
    out = []
    for tk, g in L.groupby("ticker", sort=False):
        d0, c0 = f.at[tk, "d0"], float(f.at[tk, "c0"])
        s = g[g.d == d0]
        if len(s) != 1 or not (float(s.close.iloc[0]) > 0) or not (c0 > 0):
            continue
        lo_t = (pd.Timestamp(d0) - pd.DateOffset(years=years)).strftime("%Y-%m-%d")
        p = g[(g.d < d0) & (g.d >= lo_t) & (g.series == s.series.iloc[0])].sort_values("d")
        if p.empty or (pd.Timestamp(d0) - pd.Timestamp(p.d.iloc[-1])).days > 10:
            continue
        k = c0 / float(s.close.iloc[0])
        r = pd.DataFrame({"ticker": tk, "d": p.d.to_numpy()})
        for a, b in PX.items():
            if a in A.columns:
                r[a] = p[b].to_numpy(float) * k
        if "v" in A.columns:
            r["v"] = p.volume.to_numpy(float) / k
        out.append(r)
    if not out:
        return A
    P = pd.concat(out, ignore_index=True)
    for col in A.columns:
        if col not in P.columns:
            P[col] = False if A[col].dtype == bool else None
    P = P[A.columns]
    return pd.concat([P, A], ignore_index=True).sort_values(["ticker", "d"], kind="stable").reset_index(drop=True)
