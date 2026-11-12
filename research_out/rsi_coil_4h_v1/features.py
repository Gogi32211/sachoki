"""RSI_COIL_4H_V1 — features (NO outcomes are read). usage (repo root):
    nice -n 15 backend/.venv/bin/python research_out/rsi_coil_4h_v1/features.py

Signals = RSI_COIL_RETEST_V1 'main' signals, Book21.ok.
h4_min_ret = min 4H RSI14 over the 1D retest days (day after the LAST 1D bar with RSI >= 55 in t−20..t−1, through t−1).
  2004-21: hist_1d/intraday/4h/<series>.parquet (rsi_14; bins 09:30-13:30 and 13:30-16:00 ET, 2 per day).
  2022-26: built from the Massive 1m B store (<sym>/<year>.parquet): the same two regular-session bins, bin close = last 1m close,
           Wilder RSI14 from the first 2022 bar; validated vs the hist 4H store on 2020-21 through the A store (check() → features.out).
           Signals whose retest span starts before 2022-03-15 are dropped (4H warm-up ≈ 2 bars/day).
h1_min_ret joined from rsi_coil_mtf_v1 (2004-21) and rsi_coil_mtf_hold_v1 (2022-26).
Threshold Q4 = the 4H-min value at the 32.7th percentile of the 2004-21 signals (= the share of F6 = 1H min < 25), fixed here, no outcome.
Output data/h4.parquet (ticker, d, h4_min_ret, h1_min_ret, era) + data/threshold.json."""
import os, sys, time, json
H = os.path.dirname(os.path.abspath(__file__)); RO = os.path.dirname(H)
sys.path.insert(0, f"{RO}/protocol_v2")
import numpy as np, pandas as pd  # noqa: E401
import logging; logging.disable(logging.WARNING)  # noqa: E401,E702
from book2 import Book21  # noqa: E402
t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
I4 = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday/4h"; B1M = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m"


def h4_bars(paths):
    x = pd.concat([pd.read_parquet(p, columns=["t", "c"]) for p in paths]).sort_values("t").drop_duplicates("t")
    ts = pd.to_datetime(x.t, unit="ms", utc=True).dt.tz_convert("America/New_York"); mins = (ts.dt.hour * 60 + ts.dt.minute).to_numpy()
    k = (mins >= 570) & (mins < 960)
    g = pd.DataFrame({"day": ts.dt.strftime("%Y-%m-%d").to_numpy()[k], "b": (mins[k] >= 810).astype(int), "c": x.c.to_numpy()[k]})
    return g.groupby(["day", "b"]).c.last().reset_index()


def rsi14(c):
    d = np.diff(c, prepend=np.nan); up = pd.Series(np.where(d > 0, d, 0.0)); dn = pd.Series(np.where(d < 0, -d, 0.0))
    return (100 - 100 / (1 + up.ewm(alpha=1 / 14, adjust=False).mean() / dn.ewm(alpha=1 / 14, adjust=False).mean())).to_numpy()


def check():
    for s in ("AMD", "AA", "AAPL", "KO", "F"):
        g = h4_bars([f"{B1M}/A/{s}/{y}.parquet" for y in (2020, 2021)]); g["rsi"] = rsi14(g.c.to_numpy())
        h = pd.read_parquet(f"{I4}/{s}.parquet", columns=["date", "close", "rsi_14"]); h = h[h.date >= "2020-01-01"]
        h["day"] = h.date.dt.strftime("%Y-%m-%d"); h["b"] = h.groupby("day").cumcount()
        m = g.merge(h, on=["day", "b"]); m = m[m.day >= "2020-09-01"]
        log("check", s, "bars", len(m), "close match", round(float(np.mean(np.isclose(m.c, m.close, rtol=1e-3))), 4),
            "rsi corr", round(float(np.corrcoef(m.rsi, m.rsi_14)[0, 1]), 5), "mean|diff|", round(float(np.mean(np.abs(m.rsi - m.rsi_14))), 3))


def span_min(dm, g):
    days = dm.index.to_numpy(); v = dm.to_numpy()
    lo_i = np.searchsorted(days, g.span_lo.to_numpy(), "left"); hi_i = np.searchsorted(days, g.span_hi.to_numpy(), "right")
    return np.array([np.nanmin(v[a_:b_]) if b_ > a_ and np.isfinite(v[a_:b_]).any() else np.nan for a_, b_ in zip(lo_i, hi_i)])


check()
bk = Book21(first="2004-01-02", last="2026-10-28"); D = bk.D; tk = bk.tk
rsi = bk.B["rsi_14"].to_numpy(float); ser = bk.B["series"].to_numpy(); sym = bk.B["sym"].to_numpy()
E = pd.read_parquet(f"{RO}/rsi_coil_retest_v1/data/events.parquet"); E = E[(E.variant == "main") & (E.kind == "signal")]
r = bk.rows_of("ticker", E.ticker.to_numpy(), E.d.to_numpy()); r = r[r >= 0]; r = r[bk.ok[r]]
lp = np.full(len(r), -1)
for k in range(1, 21):
    j = r - k; hit = (lp < 0) & (rsi[j] >= 55); lp[hit] = j[hit]
S = pd.DataFrame({"row": r, "series": ser[r], "sym": sym[r], "d": D[r], "span_lo": D[np.maximum(lp + 1, 0)], "span_hi": D[r - 1]})
HIST, NEW = S[S.d <= "2021-12-31"], S[(S.d >= "2022-01-03") & (S.span_lo >= "2022-03-15")]
log("signals hist", len(HIST), "new", len(NEW))
out = []
for i, (s, g) in enumerate(HIST.groupby("series")):
    f = f"{I4}/{s}.parquet"
    if not os.path.exists(f):
        continue
    a = pd.read_parquet(f, columns=["date", "rsi_14"]); a["day"] = a.date.dt.strftime("%Y-%m-%d")
    out.append(pd.DataFrame({"row": g.row.to_numpy(), "h4_min_ret": span_min(a.groupby("day").rsi_14.min(), g), "era": "hist"}))
    if i % 2000 == 0:
        log("hist series", i)
for i, (s, g) in enumerate(NEW.groupby("sym")):
    ps = [f"{B1M}/B/{s}/{y}.parquet" for y in range(2022, 2027) if os.path.exists(f"{B1M}/B/{s}/{y}.parquet")]
    if not ps:
        continue
    b = h4_bars(ps); b["rsi"] = rsi14(b.c.to_numpy())
    out.append(pd.DataFrame({"row": g.row.to_numpy(), "h4_min_ret": span_min(b.groupby("day").rsi.min(), g), "era": "new"}))
    if i % 1000 == 0:
        log("new sym", i)
F = pd.concat(out, ignore_index=True); F["ticker"] = tk[F.row]; F["d"] = D[F.row]
h1a = pd.read_parquet(f"{RO}/rsi_coil_mtf_v1/data/mtf.parquet", columns=["ticker", "d", "h1_min_ret"])
h1b = pd.read_parquet(f"{RO}/rsi_coil_mtf_hold_v1/data/h1hold.parquet", columns=["ticker", "d", "h1_min_ret"])
F = F.merge(pd.concat([h1a, h1b]).drop_duplicates(["ticker", "d"]), on=["ticker", "d"], how="left")
q = float(np.nanpercentile(F.loc[F.era == "hist", "h4_min_ret"], 32.7))
json.dump({"Q4": round(q, 2), "basis": "32.7th percentile of 2004-21 signals' h4_min_ret (= F6 share)"}, open(f"{H}/data/threshold.json", "w"))
F.drop(columns="row").to_parquet(f"{H}/data/h4.parquet", index=False)
for e in ("hist", "new"):
    x = F[F.era == e]
    log(e, "n", len(x), "h4 known", round(float(x.h4_min_ret.notna().mean()), 3), "h1 known", round(float(x.h1_min_ret.notna().mean()), 3),
        "h4 pct", x.h4_min_ret.describe(percentiles=[.1, .327, .5, .9]).round(1).to_dict(), "share < Q4", round(float((x.h4_min_ret < q).mean()), 3),
        "overlap: share of 4H-wash also 1H<25", round(float(((x.h4_min_ret < q) & (x.h1_min_ret < 25)).sum() / max((x.h4_min_ret < q).sum(), 1)), 3))
log("Q4", round(q, 2))
