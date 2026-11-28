"""Nested 1M → 2W → 1W → 1D anatomy for one ticker (default AMD), 20-year daily source (Book21 stitched frame 2003-09.. + app DB
tail). Every TF is aggregated from the SAME daily bars and run through the SAME engine as the app (main.api_bar_signals →
_bar_to_db_row → enricher), so a monthly T/Z/L code means exactly what it means on 1D. Read-only on all DBs.
Period label = first trading day of the period. 2W anchor = even (Monday-based) week index since 1970 (TradingView may differ).
usage (repo root): backend/.venv/bin/python research_out/mtf_nest_amd/build_amd.py [TICKER]"""
import os, sys, time
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; BK = f"{ROOT}/backend"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, BK); os.chdir(BK)
import logging; logging.disable(logging.WARNING)
import pandas as pd, numpy as np, duckdb
import studio.paths as P
TK = sys.argv[1] if len(sys.argv) > 1 else "AMD"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:5.0f}s]", *a, flush=True)
B = pd.read_parquet('/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet', filters=[('sym', '==', TK)],
                    columns=['d', 'open', 'high', 'low', 'close', 'volume'])
c = duckdb.connect(P.ANALYTICS_DB, read_only=True)
A = c.execute(f"select distinct cast(date as varchar) d,open,high,low,close,volume from bars where ticker='{TK}' and date > '{B.d.max()}' order by d").fetchdf(); c.close()
X = pd.concat([B, A]).drop_duplicates('d').sort_values('d').reset_index(drop=True)
X['dt'] = pd.to_datetime(X.d)
log(TK, "daily", len(X), X.d.min(), X.d.max())
dayN = X.dt.values.astype("datetime64[D]").astype(np.int64); wk = (dayN + 3) // 7
keys = {"1D": np.arange(len(X)), "1W": wk, "2W": wk // 2, "1M": (X.dt.dt.year * 12 + X.dt.dt.month).to_numpy()}
import main
from studio.incremental_delta import _bar_to_db_row
from studio.enricher import enrich_ticker_df
cols = set(duckdb.connect(P.ANALYTICS_DB, read_only=True).execute("describe bars").fetchdf().column_name)
KEEP = ["date", "open", "high", "low", "close", "volume", "t_sig", "z_sig", "l_sig", "vol_bucket", "combo_sig", "g_sig", "b_sig",
        "fly_sig", "ult_sig", "vol_sig", "rtb_phase", "beta_zone", "gog_tier", "all_signals_text"]
for tf, k in keys.items():
    g = X.groupby(k, sort=False)
    df = pd.DataFrame({"open": g.open.first(), "high": g.high.max(), "low": g.low.min(), "close": g.close.last(),
                       "volume": g.volume.sum(), "dt": g.dt.first(), "last": g.d.last(), "nd": g.d.size()}).reset_index(drop=True)
    ix = pd.DatetimeIndex(df.dt).tz_localize("UTC")
    E = df[["open", "high", "low", "close", "volume"]].set_index(ix)
    bars = main.api_bar_signals(TK, tf="1d" if tf == "1D" else "1w", bars=len(E), universe="sp500", _df=E)
    rows = []
    for b in bars:
        try: rows.append(_bar_to_db_row(TK, b, "sp500", cols))
        except Exception: pass
    rd = pd.DataFrame(rows); rd["date"] = pd.to_datetime(rd["date"], errors="coerce"); rd = rd.dropna(subset=["date"]).sort_values("date").reset_index(drop=True)
    en = enrich_ticker_df(rd)
    out = en[[x for x in KEEP if x in en.columns]].copy()
    out["date"] = pd.to_datetime(out.date).dt.strftime("%Y-%m-%d")
    meta = df.assign(date=df.dt.dt.strftime("%Y-%m-%d"))[["date", "last", "nd"]]
    out = out.merge(meta, on="date", how="left")
    out.to_parquet(f"{H}/{TK}_{tf}.parquet", index=False)
    log(tf, "bars", len(out), "codes T", int(out.t_sig.fillna("").ne("").sum()), "Z", int(out.z_sig.fillna("").ne("").sum()))
log("done")
