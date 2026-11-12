"""RSI_COIL_MTF_V1 — intraday RSI around the 1D RSI-coil signal (NO outcomes are read). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/rsi_coil_mtf_v1/features.py

Signals = RSI_COIL_RETEST_V1 'main' signals (research_out/rsi_coil_retest_v1/data/events.parquet), 2004-2021, Book21.ok.
Intraday = hist_1d/intraday/{1h,15m}/<series>.parquet (rsi_14 per bar, continuous; 2003-2021), joined by Book21 series + day.
At the close of the signal day t (causal):
  h1_close    = 1H RSI of the last 1H bar of day t
  m15_close   = 15m RSI of the last 15m bar of day t
  h1_min_ret  = min 1H RSI over the 1D retest days: from the day after the LAST 1D bar with RSI >= 55 in t−20..t−1, through t−1
Output data/mtf.parquet (ticker = chain, d, series, h1_close, m15_close, h1_min_ret, n_ret_days)."""
import os, sys, time
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
IDIR = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday"

bk = Book21(first="2004-01-02", last="2026-10-28"); n = bk.n; tk = bk.tk; D = bk.D
rsi = bk.B["rsi_14"].to_numpy(float); ser = bk.B["series"].to_numpy()
E = pd.read_parquet(f"{RO}/rsi_coil_retest_v1/data/events.parquet")
E = E[(E.variant == "main") & (E.kind == "signal") & (E.d <= "2021-12-31")]
r = bk.rows_of("ticker", E.ticker.to_numpy(), E.d.to_numpy()); r = r[(r >= 0)]; r = r[bk.ok[r]]
log("signals 2004-21 ok", len(r))
# last push bar in t-20..t-1 (same chain: the coil window lies inside the chain by construction)
lp = np.full(len(r), -1)
for k in range(1, 21):
    j = r - k; hit = (lp < 0) & (rsi[j] >= 55)
    lp[hit] = j[hit]
S = pd.DataFrame({"row": r, "series": ser[r], "d": D[r], "lp": lp})
S["span_lo"] = D[np.maximum(S.lp.to_numpy() + 1, 0)]; S["span_hi"] = D[r - 1]; S["n_ret_days"] = r - 1 - S.lp.to_numpy()
out = []
for i, (s, g) in enumerate(S.groupby("series")):
    f1, f15 = f"{IDIR}/1h/{s}.parquet", f"{IDIR}/15m/{s}.parquet"
    if not os.path.exists(f1):
        continue
    a = pd.read_parquet(f1, columns=["date", "rsi_14"]); a["day"] = a.date.dt.strftime("%Y-%m-%d")
    h_last = a.groupby("day").rsi_14.last(); h_min = a.groupby("day").rsi_14.min()
    if os.path.exists(f15):
        b = pd.read_parquet(f15, columns=["date", "rsi_14"]); b["day"] = b.date.dt.strftime("%Y-%m-%d"); m_last = b.groupby("day").rsi_14.last()
    else:
        m_last = pd.Series(dtype=float)
    days = h_min.index.to_numpy(); hv = h_min.to_numpy()
    lo_i = np.searchsorted(days, g.span_lo.to_numpy(), "left"); hi_i = np.searchsorted(days, g.span_hi.to_numpy(), "right")
    mins = np.array([np.nanmin(hv[a_:b_]) if b_ > a_ and np.isfinite(hv[a_:b_]).any() else np.nan for a_, b_ in zip(lo_i, hi_i)])
    out.append(pd.DataFrame({"row": g.row.to_numpy(), "h1_close": h_last.reindex(g.d).to_numpy(), "m15_close": m_last.reindex(g.d).to_numpy(),
                             "h1_min_ret": mins, "n_ret_days": g.n_ret_days.to_numpy()}))
    if i % 1000 == 0:
        log("series", i)
F = pd.concat(out, ignore_index=True); F["ticker"] = tk[F.row]; F["d"] = D[F.row]; F["series"] = ser[F.row]
F.drop(columns="row").to_parquet(f"{H}/data/mtf.parquet", index=False)
log("coverage", len(F), "of", len(r), {c: round(float(F[c].notna().mean()), 3) for c in ("h1_close", "m15_close", "h1_min_ret")})
for c in ("h1_close", "m15_close", "h1_min_ret"):
    print(c, F[c].describe(percentiles=[.1, .25, .5, .75, .9]).round(1).to_dict(), flush=True)
fl = {"F1 h1>=60": F.h1_close >= 60, "F2 h1<50": F.h1_close < 50, "F3 m15>=60": F.m15_close >= 60, "F4 m15<50": F.m15_close < 50,
      "F5 h1min>=35": F.h1_min_ret >= 35, "F6 h1min<25": F.h1_min_ret < 25}
log("filter shares", {k: round(float(v.mean()), 3) for k, v in fl.items()})
