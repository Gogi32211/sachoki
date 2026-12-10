"""🙈 Blind Replay — sample pool builder (one-off, heavy ~2 min; run outside the backend process).

User 2026-12-10: measure the user's own chart reading on hidden-future historical charts (LONG / SHORT / SKIP + confidence +
reasons), clean chart vs full Superchart marks 50/50, half random bars and half Edge-fire bars.

Pool = analytics-lake rows (bars_1d.parquet order) that are:
  • dated 2004-01-02 … 2021-11-30 (the 20-session outcome ends inside 2021; 2022-26 never shown),
  • in that day's liquid-500 (close ≥ 8, close × avg_vol_20d ≥ 3 M, top 500 by close × avg_vol_20d — known at the close),
  • ≥ 260 bars after the series start (EMA200 warm-up + a 150-bar view) and ≥ 21 bars before the series end.
Column `fire` = the bar carries ≥ 1 hist Edge fire (any EDGE:* atom of the lake).
usage: cd backend && nice -n 10 .venv/bin/python blind_replay_pool.py"""
import os, sys, time, json
import numpy as np, pandas as pd, pyarrow.parquet as pq

HERE = os.path.dirname(os.path.abspath(__file__))
OUT_DIR = os.path.join(HERE, "..", "data", "blind_replay")


def main():
    from analytics import paths
    from analytics.engine import Store
    t0 = time.time(); log = lambda *a: print(f"[{time.time() - t0:5.0f}s]", *a, flush=True)
    T = pq.read_table(paths.BARS, columns=["ticker", "d", "close", "avg_vol_20d"])
    tk = T.column("ticker").to_pandas().astype("category"); d = T.column("d").to_pandas().to_numpy()
    c = T.column("close").to_numpy(); av = T.column("avg_vol_20d").to_numpy(); del T
    n = len(c); code = tk.cat.codes.to_numpy()
    assert (np.diff(code) >= 0).all(), "lake bars must be sorted by ticker"
    starts = np.r_[0, np.flatnonzero(code[1:] != code[:-1]) + 1]; ends = np.r_[starts[1:], n]
    pos = np.arange(n) - np.repeat(starts, ends - starts); left = np.repeat(ends, ends - starts) - np.arange(n)
    dv = c * av
    liq = (c >= 8) & (dv >= 3e6) & np.isfinite(dv)
    rk = pd.Series(np.where(liq, dv, np.nan)).groupby(d).rank(ascending=False, method="first").to_numpy()
    elig = liq & (rk <= 500) & (d >= "2004-01-02") & (d <= "2021-11-30") & (pos >= 260) & (left >= 22)
    log("lake rows", n, "| eligible", int(elig.sum()), "| days", len(np.unique(d[elig])))
    st = Store.get(); fire = np.zeros(n, bool)
    for nm in st.meta["names"]:
        if nm.startswith("EDGE:"):
            fire[st.atom_rows(nm)] = True
    rows = np.flatnonzero(elig)
    P = pd.DataFrame({"row": rows.astype(np.int64), "ticker": tk.to_numpy()[rows].astype(str), "d": d[rows], "fire": fire[rows]})
    os.makedirs(OUT_DIR, exist_ok=True)
    P.to_parquet(os.path.join(OUT_DIR, "pool.parquet"), index=False)
    json.dump({"built": time.strftime("%Y-%m-%dT%H:%M:%S"), "rows": int(len(P)), "fire_rows": int(P.fire.sum()),
               "tickers": int(P.ticker.nunique()), "lake_built": st.built}, open(os.path.join(OUT_DIR, "pool_meta.json"), "w"), indent=1)
    log("pool", len(P), "| fire share", round(float(P.fire.mean()), 3), "| tickers", P.ticker.nunique(), "| by year", P.d.str[:4].value_counts().sort_index().to_dict())


if __name__ == "__main__":
    sys.path.insert(0, HERE)
    main()
