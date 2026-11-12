"""RSI_COIL_MTF_HOLD_V1 — features (NO outcomes are read). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/rsi_coil_mtf_hold_v1/features.py

HOLDOUT read of RSI_COIL_MTF_V1's F6 on 2022-26, which no study has looked at.
Signals = RSI_COIL_RETEST_V1 'main' signals 2022-01-03..2026-10-28, Book21.ok.
1H RSI14 is built from the Massive 1m B store (intraday_1m/B/<sym>/<year>.parquet, 2022-26):
  regular session 09:30-16:00 America/New_York, hourly bins from 09:30 (7 per day, last = 15:30-16:00), bin close = last 1m close,
  Wilder RSI14 (ewm alpha 1/14, adjust False) on the bin closes from the series' first 2022 bar.
  Validated against the hist 1H store (rsi_14) on 2020-21 via the A store: AMD / AA / AAPL / KO / F close match 1.000, RSI corr 1.0000,
  mean |diff| 0.02 (h1check in the session scratchpad; reproduced in features.out by check()).
  Warm-up: signals whose 1D retest span starts before 2022-02-15 are dropped.
h1_min_ret = min 1H RSI over the 1D retest days (day after the last 1D bar with RSI >= 55 in t−20..t−1, through t−1), as in RSI_COIL_MTF_V1.
Join: the Book21 raw symbol of the signal day (sym) = the B-store directory (prod tickers + ETFs: a survivor universe — F6 and its
complement are compared inside it)."""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
B1M = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m"; HI = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/1h"


def h1_bars(paths):
    x = pd.concat([pd.read_parquet(p, columns=["t", "c"]) for p in paths]).sort_values("t").drop_duplicates("t")
    ts = pd.to_datetime(x.t, unit="ms", utc=True).dt.tz_convert("America/New_York"); mins = (ts.dt.hour * 60 + ts.dt.minute).to_numpy()
    k = (mins >= 570) & (mins < 960)
    g = pd.DataFrame({"day": ts.dt.strftime("%Y-%m-%d").to_numpy()[k], "b": (mins[k] - 570) // 60, "c": x.c.to_numpy()[k]})
    return g.groupby(["day", "b"]).c.last().reset_index()


def rsi14(c):
    d = np.diff(c, prepend=np.nan); up = pd.Series(np.where(d > 0, d, 0.0)); dn = pd.Series(np.where(d < 0, -d, 0.0))
    return (100 - 100 / (1 + up.ewm(alpha=1 / 14, adjust=False).mean() / dn.ewm(alpha=1 / 14, adjust=False).mean())).to_numpy()


def check():
    for s in ("AMD", "AA", "AAPL", "KO", "F"):
        g = h1_bars([f"{B1M}/A/{s}/{y}.parquet" for y in (2020, 2021)]); g["rsi"] = rsi14(g.c.to_numpy())
        h = pd.read_parquet(f"{HI}/{s}.parquet", columns=["date", "close", "rsi_14"]); h = h[h.date >= "2020-01-01"]
        h["day"] = h.date.dt.strftime("%Y-%m-%d"); h["b"] = h.groupby("day").cumcount()
        m = g.merge(h, on=["day", "b"]); m = m[m.day >= "2020-06-01"]
        log("check", s, "close match", round(float(np.mean(np.isclose(m.c, m.close, rtol=1e-3))), 4), "rsi corr", round(float(np.corrcoef(m.rsi, m.rsi_14)[0, 1]), 5),
            "mean|diff|", round(float(np.mean(np.abs(m.rsi - m.rsi_14))), 3))


check()
bk = Book21(first="2004-01-02", last="2026-10-28"); D = bk.D; tk = bk.tk
rsi = bk.B["rsi_14"].to_numpy(float); sym = bk.B["sym"].to_numpy()
E = pd.read_parquet(f"{RO}/rsi_coil_retest_v1/data/events.parquet")
E = E[(E.variant == "main") & (E.kind == "signal") & (E.d >= "2022-01-03")]
r = bk.rows_of("ticker", E.ticker.to_numpy(), E.d.to_numpy()); r = r[r >= 0]; r = r[bk.ok[r]]
lp = np.full(len(r), -1)
for k in range(1, 21):
    j = r - k; hit = (lp < 0) & (rsi[j] >= 55); lp[hit] = j[hit]
S = pd.DataFrame({"row": r, "sym": sym[r], "d": D[r], "span_lo": D[np.maximum(lp + 1, 0)], "span_hi": D[r - 1]})
S = S[S.span_lo >= "2022-02-15"]
log("signals 2022-26 ok (after warm-up cut)", len(S), "syms", S.sym.nunique())
out = []; miss = 0
for i, (s, g) in enumerate(S.groupby("sym")):
    ps = [f"{B1M}/B/{s}/{y}.parquet" for y in range(2022, 2027) if os.path.exists(f"{B1M}/B/{s}/{y}.parquet")]
    if not ps:
        miss += len(g); continue
    b = h1_bars(ps); b["rsi"] = rsi14(b.c.to_numpy())
    dm = b.groupby("day").rsi.min(); days = dm.index.to_numpy(); v = dm.to_numpy()
    lo_i = np.searchsorted(days, g.span_lo.to_numpy(), "left"); hi_i = np.searchsorted(days, g.span_hi.to_numpy(), "right")
    mins = np.array([np.nanmin(v[a_:b_]) if b_ > a_ and np.isfinite(v[a_:b_]).any() else np.nan for a_, b_ in zip(lo_i, hi_i)])
    out.append(pd.DataFrame({"row": g.row.to_numpy(), "h1_min_ret": mins}))
    if i % 1000 == 0:
        log("sym", i)
F = pd.concat(out, ignore_index=True); F["ticker"] = tk[F.row]; F["d"] = D[F.row]; F["sym"] = sym[F.row]
F.drop(columns="row").to_parquet(f"{H}/data/h1hold.parquet", index=False)
log("coverage", int(F.h1_min_ret.notna().sum()), "of", len(S), "(no 1m dir:", miss, ")")
log("h1_min_ret", F.h1_min_ret.describe(percentiles=[.1, .25, .33, .5, .75, .9]).round(1).to_dict(), "F6 share", round(float((F.h1_min_ret < 25).mean()), 3))
