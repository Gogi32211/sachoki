"""1W and 2W engine codes (t_sig / z_sig / l_sig / vol_bucket) for every Book21 chain that was ever in the liquid-500, 2004-26.
Same aggregation + engine as research_out/mtf_nest_amd/build_amd.py (parity 99-100 % vs the app). Output: codes_W.parquet
(chain, tf, first, last, t, z, l, vb). Resumable per chunk. usage (repo root): backend/.venv/bin/python research_out/mtf_nest_acc/build_codes.py [workers]"""
import os, sys, time, glob
ROOT = "/Users/sachoki/Desktop/sachoki-desktop"; BK = f"{ROOT}/backend"; H = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, f"{ROOT}/research_out/protocol_v2"); sys.path.insert(0, f"{ROOT}/research_out/hist_1d_v1")
import numpy as np, pandas as pd
import logging; logging.disable(logging.WARNING)
OUT = f"{H}/parts"; os.makedirs(OUT, exist_ok=True)
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
_COLS = None


def _init():
    global _COLS
    sys.path.insert(0, BK); os.chdir(BK)
    import logging; logging.disable(logging.WARNING)
    import duckdb, studio.paths as P, main  # noqa
    _COLS = set(duckdb.connect(P.ANALYTICS_DB, read_only=True).execute("describe bars").fetchdf().column_name)


def one(item):
    chain, X = item
    import main
    from studio.incremental_delta import _bar_to_db_row
    from studio.enricher import enrich_ticker_df
    out = []
    dt = pd.to_datetime(X.d.to_numpy()); wk = (dt.values.astype("datetime64[D]").astype(np.int64) + 3) // 7
    for tf, k in (("1W", wk), ("2W", wk // 2)):
        try:
            g = X.groupby(k, sort=False)
            df = pd.DataFrame({"open": g.open.first(), "high": g.high.max(), "low": g.low.min(), "close": g.close.last(),
                               "volume": g.volume.sum(), "first": g.d.first(), "last": g.d.last()}).reset_index(drop=True)
            if len(df) < 30: continue
            E = df[["open", "high", "low", "close", "volume"]].set_index(pd.DatetimeIndex(pd.to_datetime(df["first"])).tz_localize("UTC"))
            bars = main.api_bar_signals(str(chain), tf="1w", bars=len(E), universe="sp500", _df=E)
            rows = []
            for b in bars:
                try: rows.append(_bar_to_db_row(str(chain), b, "sp500", _COLS))
                except Exception: pass
            rd = pd.DataFrame(rows); rd["date"] = pd.to_datetime(rd["date"], errors="coerce"); rd = rd.dropna(subset=["date"]).sort_values("date").reset_index(drop=True)
            en = enrich_ticker_df(rd)
            en["first"] = pd.to_datetime(en.date).dt.strftime("%Y-%m-%d")
            m = en[["first", "t_sig", "z_sig", "l_sig", "vol_bucket"]].merge(df[["first", "last"]], on="first", how="inner")
            m["chain"] = chain; m["tf"] = tf; out.append(m)
        except Exception as e:
            print("ERR", chain, tf, str(e)[:100], flush=True)
    return pd.concat(out) if out else None


if __name__ == "__main__":
    from book2 import Book21
    from multiprocessing import Pool
    W = int(sys.argv[1]) if len(sys.argv) > 1 else 4
    bk = Book21(first="2004-01-02", last="2026-10-28"); B = bk.B
    dv = bk.c * B.avg_vol_20d.to_numpy(float)
    L500 = bk.ok & (pd.Series(dv).where(bk.ok).groupby(bk.D).rank(ascending=False, method="first").to_numpy() <= 500)
    chains = np.unique(bk.tk[L500]); log("chains ever in L500", len(chains))
    F = pd.DataFrame({"chain": bk.tk, "d": bk.D, "open": bk.o, "high": bk.h, "low": bk.l, "close": bk.c, "volume": B.volume.to_numpy(float)})
    F = F[F.chain.isin(set(chains))]; del bk, B
    groups = list(F.groupby("chain", sort=True)); del F
    CH = 200
    for s in range(0, len(groups), CH):
        f = f"{OUT}/part_{s:05d}.parquet"
        if os.path.exists(f): continue
        with Pool(W, initializer=_init) as pool:
            res = [r for r in pool.imap_unordered(one, groups[s:s + CH], chunksize=4) if r is not None]
        pd.concat(res).to_parquet(f, index=False); log("chunk", s, "→", len(res), "chains")
    pd.concat([pd.read_parquet(p) for p in sorted(glob.glob(f"{OUT}/part_*.parquet"))]).to_parquet(f"{H}/codes_W.parquet", index=False)
    log("done")
