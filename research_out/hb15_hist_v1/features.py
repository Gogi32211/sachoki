"""HB15_HIST_V1 — features, NO outcomes. Rebuilds the 🧗 High-Base 15m-Dip trigger for 2003-21 from the Massive 1-minute archive
(intraday_1m/A, split-adjusted, all sessions) exactly the way the app builds it on 2021-26:
  15m bar   = regular session only (09:30-16:00 America/New_York), close = last 1m close in the 15-minute bucket
  rsi15     = Wilder RSI(14) on the 15m closes, continuous across days (alpha 1/14, adjust=False, min_periods=1), rounded to 0.1
  day value = MIN rsi15 of the ET day   (app: build_m15_dayrsi.py over studio_15m.duckdb)
  warm-up   = the first 5 ET days of every series are dropped (the app's cache starts mid-history, ours at listing)
Daily context on the rename-stitched frame (Book21's frame; chain = ticker), as edge_replay.E_highbase15:
  close > EMA200 (ewm span 200, adjust=False, per chain; ≥ 200 prior bars required — warm-up contract)
  · rsi_14 (frame, Wilder) in [40, 60] · close ≥ 0.85 × max(high of the 20 prior bars) · close > open · day-min rsi15 ≤ 28
Outputs data/m15_daymin.parquet (series, d, rsi15) and data/events.parquet (ticker, series, sym, d) + data/ctx_counts.json.
usage: backend/.venv/bin/python research_out/hb15_hist_v1/features.py [m15|events|all]"""
import os, sys, json, time, glob
from multiprocessing import Pool
import numpy as np, pandas as pd

H = os.path.dirname(os.path.abspath(__file__)); DD = f"{H}/data"; os.makedirs(DD, exist_ok=True)
M1 = "/Volumes/QUANT_RESEARCH/source_data/massive/intraday_1m/A"
STITCHED = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/bars_hist_2026_stitched.parquet"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
Q = """select (t // 900000) b, arg_max(c, t) c, min(cast(to_timestamp(t / 1000) as date)) d
       from read_parquet('{p}/*.parquet')
       where hour(to_timestamp(t / 1000)) * 60 + minute(to_timestamp(t / 1000)) between 570 and 959
       group by 1 order by 1"""


def one(series):
    import duckdb
    c = duckdb.connect(); c.execute("SET TimeZone='America/New_York'"); c.execute("SET threads=1")
    try:
        df = c.execute(Q.format(p=f"{M1}/{series}")).fetchdf()
    except Exception as e:
        return series, None, str(e)[:120]
    if len(df) < 30:
        return series, None, "short"
    x = df.c.to_numpy(float); dlt = np.diff(x, prepend=np.nan)
    up = pd.Series(np.clip(dlt, 0, None)).ewm(alpha=1 / 14, adjust=False, min_periods=1).mean()
    dn = pd.Series(np.clip(-dlt, 0, None)).ewm(alpha=1 / 14, adjust=False, min_periods=1).mean()
    rsi = (100 - 100 / (1 + up / dn.replace(0, 1e-10))).round(1)
    out = pd.DataFrame({"d": df.d.astype(str), "rsi15": rsi.to_numpy()}).dropna().groupby("d", sort=True).rsi15.min().reset_index()
    out = out.iloc[5:]                                                           # warm-up: first 5 ET days of the series
    out.insert(0, "series", series)
    return series, out, None


def m15():
    S = sorted(os.listdir(M1)); log("series", len(S))
    parts, bad = [], {}
    with Pool(8) as P:
        for i, (s, out, err) in enumerate(P.imap_unordered(one, S, chunksize=8)):
            if out is not None:
                parts.append(out)
            else:
                bad[s] = err
            if (i + 1) % 500 == 0:
                log(f"{i + 1}/{len(S)}")
    M = pd.concat(parts, ignore_index=True); M.to_parquet(f"{DD}/m15_daymin.parquet", index=False)
    json.dump({"series": len(S), "built": len(parts), "failed": bad}, open(f"{DD}/m15_build.json", "w"), indent=0)
    log("m15 rows", len(M), "series", M.series.nunique(), "failed", len(bad))


def events():
    B = pd.read_parquet(STITCHED, columns=["ticker", "series", "sym", "d", "open", "high", "close", "rsi_14"])
    B = B.sort_values(["ticker", "d"]).reset_index(drop=True); B["d"] = B.d.astype(str); g = B.groupby("ticker", sort=False)
    e200 = g.close.transform(lambda s: s.ewm(span=200, adjust=False).mean())
    nbar = g.cumcount()
    hi20 = g.high.transform(lambda s: s.shift(1).rolling(20).max())
    ctx = (nbar >= 200) & (B.close > e200) & B.rsi_14.between(40, 60) & (B.close >= 0.85 * hi20) & (B.close > B.open)
    M = pd.read_parquet(f"{DD}/m15_daymin.parquet")
    K = B[["series", "d"]].reset_index().merge(M, on=["series", "d"], how="left").set_index("index").rsi15.reindex(B.index)
    hb = ctx & (K <= 28)
    E = B.loc[hb, ["ticker", "series", "sym", "d"]].reset_index(drop=True); E.to_parquet(f"{DD}/events.parquet", index=False)
    C = B.loc[ctx & K.notna(), ["ticker", "series", "sym", "d"]].assign(trig=hb[ctx & K.notna()].to_numpy()).reset_index(drop=True)
    C.to_parquet(f"{DD}/ctx.parquet", index=False)                             # C1 control: same context, 15m RSI known
    y = B.d.str[:4]
    cnt = {"frame_rows": len(B), "ctx_rows": int(ctx.sum()), "ctx_with_m15": int((ctx & K.notna()).sum()), "events": len(E),
           "m15_coverage_of_frame_2004_21": round(float(K[(B.d >= "2004") & (B.d < "2022")].notna().mean()), 4),
           "events_by_year": E.d.str[:4].value_counts().sort_index().to_dict(),
           "ctx_m15_coverage_by_year": (ctx & K.notna()).groupby(y).sum().astype(int).to_dict()}
    json.dump(cnt, open(f"{DD}/ctx_counts.json", "w"), indent=0); log(cnt)


if __name__ == "__main__":
    what = sys.argv[1] if len(sys.argv) > 1 else "all"
    if what in ("m15", "all"):
        m15()
    if what in ("events", "all"):
        events()
