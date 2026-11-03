"""EDGE_DIST_V1 features (no outcomes read): ⚛ DIST-TR on the Book21 stitched frame + the data contract checks.
DIST-TR (core) = EMA50(close) > EMA200(close) and ATR14 < 0.70 × EMA50(ATR14) — backend/studio/bar_physics.py Wyckoff phase,
EMA = ewm(span, adjust=False) from the chain's first bar; NaN for the first 200 bars of a chain (warm-up).
The app's label also yields to UTAD (needs the L3/L4 volume flags, not in the frame): UTAD bars are NOT excluded here (rare).
Writes data/dist.parquet (ticker, d, dist) and prints: parity with the app's stored _ph_dist (v4_signals 2021-26),
Edge-fire join rate to the frame, duplicate keys.
usage: backend/.venv/bin/python research_out/edge_dist_v1/features.py"""
import os
import numpy as np
import pandas as pd
from numba import njit

H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H))
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"


@njit(cache=False)
def ema_seg(x, starts, ends, span):
    a = 2.0 / (span + 1.0); out = np.full(len(x), np.nan)
    for s, e in zip(starts, ends):
        m = np.nan
        for i in range(s, e):
            v = x[i]
            if v == v:
                m = v if m != m else a * v + (1 - a) * m
            out[i] = m
    return out


B = pd.read_parquet(STITCHED, columns=["ticker", "sym", "series", "d", "close", "atr_14"]).sort_values(["ticker", "d"]).reset_index(drop=True)
dup = int(B.duplicated(["ticker", "d"]).sum())
tk = B.ticker.to_numpy(); n = len(B)
starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1]; ends = np.r_[starts[1:], n]
c = B.close.to_numpy(float); atr = B.atr_14.to_numpy(float)
e50, e200, a50 = ema_seg(c, starts, ends, 50), ema_seg(c, starts, ends, 200), ema_seg(atr, starts, ends, 50)
age = np.arange(n) - np.repeat(starts, ends - starts)
dist = (e50 > e200) & (atr < 0.70 * a50)
dist = np.where(age >= 200, dist.astype(float), np.nan)
B["dist"] = dist
B[["ticker", "series", "sym", "d", "dist"]].to_parquet(f"{H}/data/dist.parquet", index=False)
print("frame rows", n, "dup (ticker,d)", dup, "dist share (warm)", round(float(np.nanmean(dist)), 4))
print("dist share by year", pd.Series(dist).groupby(B.d.str[:4]).mean().round(4).to_dict())

# parity with the app's stored key (v4_signals: raw symbol + date)
S = pd.read_parquet(f"{ROOT}/data/v4_signals.parquet", columns=["ticker", "date", "v4_keys"])
S["app"] = S.v4_keys.fillna("").str.contains(r"(?:^| )_ph_dist(?: |$)", regex=True)
J = S.merge(B[["sym", "d", "dist"]].rename(columns={"sym": "ticker", "d": "date"}), on=["ticker", "date"], how="inner")
J = J[J.dist.notna()]
ours, app = J.dist.astype(bool), J.app
print("parity rows", len(J), "of", len(S), "| app share", round(float(app.mean()), 4), "ours", round(float(ours.mean()), 4),
      "| P(ours|app)", round(float(ours[app].mean()), 3), "P(app|ours)", round(float(app[ours].mean()), 3),
      "Jaccard", round(float((ours & app).sum() / max((ours | app).sum(), 1)), 3))

# Edge-fire join (edge_hist_v1 fires: ticker = original series id)
F = pd.read_parquet(f"{ROOT}/research_out/edge_hist_v1/fires.parquet")
u = F[["ticker", "d"]].drop_duplicates()
m = u.merge(B[["series", "d"]].drop_duplicates(["series", "d"]).rename(columns={"series": "ticker"}), on=["ticker", "d"], how="left", indicator=True)
print("edge fire-days", len(u), "joined to frame by series", round(float((m._merge == "both").mean()), 4))
