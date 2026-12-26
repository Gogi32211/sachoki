"""hist_build/fill_intraday.py — 15-minute regular-session bars of the FILL symbols (see fill_input.py), one file per lake chain in the shape
hist_intraday_features.py reads (t = UTC ms, o h l c v). Nothing is downloaded: every source is already on the research SSD.

  ≤ 2021-12-31  massive/intraday_hist/15m/<series>.parquet          (the source of the 20-year intraday stores)
  ≥ 2022-01-01  massive/bars_from_1m/15m/<sym>.parquet, else massive/intraday_1m/C/<sym>/<year>.parquet (1m → 15m)
A chain may change its symbol: each day is read from the symbol / series that the lake shows for that day.
Basis: a day whose last 15m close is > 15 % away from the lake's daily close (another split basis) is rescaled to it, volume inversely.
usage (from backend/): .venv/bin/python hist_build/fill_intraday.py [--workers 6]   then HIST_ERA=fill hist_intraday_features.py all"""
import glob, os, sys, time
from multiprocessing import Pool
import numpy as np, pandas as pd
SD = "/Volumes/QUANT_RESEARCH/source_data"; MS = f"{SD}/massive"; F = f"{SD}/fill_1d"; OUT = f"{F}/intraday_src/15m"
FROM = "2020-07-01"; NY = "America/New_York"


def _read(sym, series, years):
    parts = []
    if min(years) <= 2021 and os.path.exists(p := f"{MS}/intraday_hist/15m/{series}.parquet"):
        x = pd.read_parquet(p, columns=["t", "o", "h", "l", "c", "v"], filters=[("t", ">=", pd.Timestamp(FROM, tz=NY).value // 10**6)])
        ts = pd.to_datetime(x.t, unit="ms", utc=True).dt.tz_convert(NY)
        x["d"] = ts.dt.strftime("%Y-%m-%d"); x["b"] = (ts.dt.hour * 60 + ts.dt.minute - 570) // 15
        parts.append(x[(x.b >= 0) & (x.b < 26) & (x.d < "2022-01-01")])
    late = [y for y in years if y >= 2022]
    if late and os.path.exists(p := f"{MS}/bars_from_1m/15m/{sym}.parquet"):
        x = pd.read_parquet(p, columns=["day", "b", "open", "high", "low", "close", "volume"]); x.columns = ["d", "b", "o", "h", "l", "c", "v"]
        x["t"] = (pd.to_datetime(x.d.astype(str)) + pd.to_timedelta(570 + 15 * x.b, unit="m")).dt.tz_localize(NY).dt.tz_convert("UTC").dt.as_unit("ms").astype("int64")
        parts.append(x)
    elif late:
        for y in late:
            if not os.path.exists(p := f"{MS}/intraday_1m/C/{sym}/{y}.parquet"): continue
            x = pd.read_parquet(p, columns=["t", "o", "h", "l", "c", "v"]).sort_values("t").drop_duplicates("t")
            ts = pd.to_datetime(x.t, unit="ms", utc=True).dt.tz_convert(NY); mins = ts.dt.hour * 60 + ts.dt.minute - 570
            x["d"] = ts.dt.strftime("%Y-%m-%d"); x["b"] = mins // 15; x["t"] = x.t - (mins % 15) * 60000 - ts.dt.second * 1000
            x = x[(mins >= 0) & (mins < 390)]
            parts.append(x.groupby(["d", "b"], sort=True).agg(t=("t", "first"), o=("o", "first"), h=("h", "max"), l=("l", "min"), c=("c", "last"), v=("v", "sum")).reset_index())
    return pd.concat([p[["d", "b", "t", "o", "h", "l", "c", "v"]] for p in parts], ignore_index=True) if parts else None


def one(a):
    chain, L = a; parts = []
    try:
        for (sym, ser), g in L.groupby(["sym", "series"], sort=False):
            x = _read(sym, ser, sorted({int(d[:4]) for d in (g.d.iat[0], g.d.iat[-1])} | set(range(int(g.d.iat[0][:4]), int(g.d.iat[-1][:4]) + 1))))
            if x is not None: parts.append(x[x.d.isin(set(g.d))])
        if not parts: return chain, 0, 0, len(L)
        X = pd.concat(parts, ignore_index=True).sort_values("t").drop_duplicates("t")
        px = L.set_index("d").close; last = X.groupby("d").c.last(); k = (px.reindex(last.index) / last)
        k = k.where(np.abs(np.log(k)) > 0.15, 1.0).fillna(1.0); kk = X.d.map(k).to_numpy(float); n_adj = int((k != 1).sum())
        for c in "ohlc": X[c] = X[c].to_numpy(float) * kk
        X["v"] = X.v.to_numpy(float) / kk
        X[["t", "o", "h", "l", "c", "v"]].to_parquet(f"{OUT}/{chain}.parquet.tmp", index=False); os.replace(f"{OUT}/{chain}.parquet.tmp", f"{OUT}/{chain}.parquet")
        return chain, len(last), n_adj, len(L)
    except Exception as e:
        return chain, -1, repr(e)[:150], len(L)


if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True); t0 = time.time()
    B = pd.read_parquet(f"{F}/bars_fill.parquet", columns=["ticker", "d", "close", "avg_vol_20d"])
    liq = (B.close >= 8) & (B.close * B.avg_vol_20d >= 3e6); n = liq.groupby(B.ticker).sum(); keep = set(n.index[n >= 60])   # = hist_db_build
    end = B.groupby("ticker").d.max()
    L = pd.read_parquet(f"{SD}/analytics_lake/bars_1d.parquet", columns=["ticker", "sym", "series", "d", "close"], filters=[("d", ">=", FROM), ("d", "<=", "2025-12-31"), ("ticker", "in", sorted(keep))])
    L = L[L.d <= L.ticker.map(end)].sort_values(["ticker", "d"]); jobs = [(t, g) for t, g in L.groupby("ticker", sort=False)]
    w = int(sys.argv[sys.argv.index("--workers") + 1]) if "--workers" in sys.argv else 6
    with Pool(w) as p: R = pd.DataFrame(p.imap_unordered(one, jobs, chunksize=8), columns=["chain", "days", "adj", "lake_days"])
    bad = R[R.days < 0]; ok = R[R.days >= 0]
    print("chains", len(R), "errors", len(bad), bad.head(5).values.tolist(), "| without any bar", int((ok.days == 0).sum()), "| days with bars", round(ok.days.sum() / ok.lake_days.sum(), 4), "| days rescaled", int(ok.adj.astype(int).sum()), f"[{time.time()-t0:.0f}s]")
    R.astype({"adj": str}).to_parquet(f"{F}/intraday_cov.parquet", index=False)
