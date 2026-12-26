"""Per-bar history of two LIVE-ONLY Superchart rows, with the app's own functions (no re-implementation):
  ⛰  vbz.compute            → vbz_state A/I/B (▲ ■ ▼) + vbz_flip ↑/↓ (⇅) for every daily bar
  🔄W turn_pct.weekly_turn  → turnw_rank / turnw_plus_rank 1-10 on each finished week's last trading day
Both are computed per ticker from the full deduped daily history, exactly as api_bar_signals does for one ticker.
Sources: prod studio_analytics.duckdb (2018..2026) and hist studio_analytics_hist.duckdb (2003..2021), both READ_ONLY.
Output: data_extra/{vbz,turnw}_{prod,hist}.parquet (ticker, date, …). DESCRIPTIVE ONLY.
usage: backend/.venv/bin/python research_out/cooccur_v3/build_vbz_turnw.py [prod|hist|both]"""
import os, sys, time
from multiprocessing import Pool
import numpy as np, pandas as pd, duckdb

H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H)); BK = f"{ROOT}/backend"
sys.path.insert(0, BK)
OUT = f"{H}/data_extra"; os.makedirs(OUT, exist_ok=True)
DBS = {"prod": f"{ROOT}/data/studio_analytics.duckdb", "hist": "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb",
       "fill": "/Volumes/QUANT_RESEARCH/source_data/fill_1d/studio_analytics_fill.duckdb"}
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
_ST = {1: "A", -1: "B", 2: "I"}; _FL = {1: "↑", -1: "↓"}


def one(args):
    tk, d, o, h, l, c, v = args
    import vbz, turn_pct
    st, fl, _, _ = vbz.compute(o, h, l, c, v)
    m = st != 0
    V = pd.DataFrame({"ticker": tk, "date": d[m], "vbz_state": [_ST[x] for x in st[m]], "vbz_flip": [_FL.get(int(x), "") for x in fl[m]]})
    try:
        W = turn_pct.weekly_turn(d, o, h, l, c, v); W = W.dropna(subset=["turnw_rank"])
        W = pd.DataFrame({"ticker": tk, "date": W.d.astype(str), "turnw_rank": W.turnw_rank.astype(int), "turnw_plus_rank": W.turnw_plus_rank.astype(int)})
    except Exception as e:
        W = pd.DataFrame(columns=["ticker", "date", "turnw_rank", "turnw_plus_rank"])
    return V, W


def build(name):
    con = duckdb.connect(DBS[name], read_only=True); con.execute("SET memory_limit='6GB'")
    df = con.execute("""SELECT ticker, CAST(date AS VARCHAR)[:10] d, open, high, low, close, volume FROM bars WHERE universe <> 'index'
                        QUALIFY row_number() OVER (PARTITION BY ticker, date ORDER BY universe) = 1 ORDER BY ticker, date""").fetchdf(); con.close()
    log(name, "rows", len(df), "tickers", df.ticker.nunique())
    tk = df.ticker.to_numpy(); starts = np.r_[0, np.flatnonzero(tk[1:] != tk[:-1]) + 1, len(df)]
    cols = [df[c].to_numpy() for c in ("d", "open", "high", "low", "close", "volume")]
    jobs = [(tk[a], *[x[a:b] for x in cols]) for a, b in zip(starts[:-1], starts[1:]) if b - a >= 21]
    del df
    Vs, Ws = [], []
    with Pool(6) as p:
        for k, (V, W) in enumerate(p.imap_unordered(one, jobs, chunksize=20)):
            Vs.append(V); Ws.append(W)
            if k % 2000 == 0:
                log(name, k, "/", len(jobs))
    V = pd.concat(Vs, ignore_index=True); W = pd.concat(Ws, ignore_index=True)
    V.to_parquet(f"{OUT}/vbz_{name}.parquet", index=False); W.to_parquet(f"{OUT}/turnw_{name}.parquet", index=False)
    log(name, "vbz rows", len(V), V.vbz_state.value_counts().to_dict(), "flips", int((V.vbz_flip != "").sum()),
        "| turnw rows", len(W), W.date.min(), W.date.max())


if __name__ == "__main__":
    which = sys.argv[1] if len(sys.argv) > 1 else "both"
    for n in (("prod", "hist") if which == "both" else (which,)):
        build(n)
    log("done")
