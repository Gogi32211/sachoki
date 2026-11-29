"""ROWS_A_HIST stage 5 — the 20-year (hist) era of three daily rows that so far existed only from 2021-07 (prod stores):
  📶 / 📶W   backend/tc_events.events_frame (the same function tc_build.py runs nightly into data/tc_signals.parquet):
             one token per daily bull / bear code (📶) and per weekly code stamped on the week's last session (📶W)
  V5         the row's own rule (build_table_marks.misc): + 1 per bullish, − 1 per bearish 📶 / 📶W code →
             V5≥+3 · V5 +1..2 · V5 -1..-2 · V5≤-3
  P/D        backend/pd_seq.compute(open, close) (pd_seq_build.py): one token per PU / PUP / PUU / DU / DUU / DUP code
  523        backend/acc_episode_build.build (ACC_EPISODE_V1 swing-zone events) run on the 20-year DB → 'acc <event>'
             (studio.paths pointed at the 20-year DB and this study's data/ dir before the import, as hist_build/run_store.py does)
Prod keeps the app's own stores (tc_signals / pd_seq / acc_events_v1, read by N0.3 through cooccur_v3/run.py and
build_table_marks.misc); only the hist parts are written: table_parts_hist/rowsA_s5_*.parquet, dates 2004-01-02 … 2021-12-31.
usage: backend/.venv/bin/python research_out/rows_a_hist/build_s5.py hist [--tickers A,B]
"""
import os
for _v in ("VECLIB_MAXIMUM_THREADS", "OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ.setdefault(_v, "1")

import sys, time, glob
from multiprocessing import Pool
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H)); BK = f"{ROOT}/backend"
sys.path.insert(0, BK); os.chdir(BK)
ERA = sys.argv[1]; assert ERA == "hist", "stage 5 writes the hist era only (prod = the app's stores)"
HDB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"
LO, HI = "2004-01-02", "2021-12-31"
OUT = os.environ.get("ROWSA_OUT") or f"{ROOT}/research_out/cooccur_v3/data_extra/table_parts_hist"
TMP = f"{H}/data/acc_tmp"
import studio.paths as _P                       # before acc_episode_build binds ANALYTICS_DB / DATA_DIR
_P.ANALYTICS_DB = HDB; _P.DATA_DIR = f"{H}/data"
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)


def _bars(tks):
    from studio.db import UNIVERSE_PRIORITY_SQL as UPS
    con = duckdb.connect(HDB, read_only=True)
    try:
        con.register("tk", pd.DataFrame({"ticker": tks}))
        return con.execute(f"""SELECT b.ticker, CAST(b.date AS VARCHAR)[:10] d, b.open o, b.high h, b.low l, b.close c, b.volume v
                               FROM bars b JOIN tk USING (ticker) WHERE b.universe <> 'index'
                               QUALIFY row_number() OVER (PARTITION BY b.ticker, b.date ORDER BY {UPS}) = 1
                               ORDER BY b.ticker, b.date""").fetchdf()
    finally:
        con.close()


def work(args):
    k, tks = args
    import logging; logging.disable(logging.WARNING)
    import tc_events as TC, pd_seq, acc_episode_build as AE
    B = _bars(tks); rows = []
    for tk, g in B.groupby("ticker", sort=False):
        ok = np.isfinite(g[["o", "h", "l", "c"]].to_numpy(float)).all(1)
        g = g[ok]
        if len(g) < 5: continue
        d = g.d.to_numpy(); o, h, l, c = (g[x].to_numpy(float) for x in "ohlc"); v = np.nan_to_num(g.v.to_numpy(float))
        try:
            m = TC.events_frame(d, o, h, l, c, v)
        except Exception as e:
            print("  tc skip", tk, str(e)[:80], flush=True); m = {}
        for dd, (a, b, cw, dw) in m.items():
            for t in a: rows.append((tk, dd, "📶", t))
            for t in b: rows.append((tk, dd, "📶", t))
            for t in cw: rows.append((tk, dd, "📶W", t))
            for t in dw: rows.append((tk, dd, "📶W", t))
            n = len(a) + len(cw) - len(b) - len(dw)
            if n: rows.append((tk, dd, "V5", "V5≥+3" if n >= 3 else "V5 +1..2" if n > 0 else "V5≤-3" if n <= -3 else "V5 -1..-2"))
        f = pd_seq.compute(o, c)
        for key in list(pd_seq.BULL) + list(pd_seq.BEAR):
            for i in np.flatnonzero(np.asarray(f[key], bool)): rows.append((tk, d[i], "P/D", key))
    os.makedirs(TMP, exist_ok=True)
    AE.OUT_Z, AE.OUT_E, AE.META = f"{TMP}/z_{k:04d}.parquet", f"{TMP}/e_{k:04d}.parquet", f"{TMP}/m_{k:04d}.json"
    import contextlib, io
    with contextlib.redirect_stdout(io.StringIO()):
        AE.build(tks)
    E = pd.read_parquet(AE.OUT_E)
    if len(E):
        E = E[E.event.fillna("") != ""]
        rows += list(zip(E.ticker, E.date.astype(str).str[:10], ["523"] * len(E), "acc " + E.event.astype(str)))
    for p in (AE.OUT_Z, AE.OUT_E):
        if os.path.exists(p): os.remove(p)
    df = pd.DataFrame(rows, columns=["ticker", "date", "row", "token"])
    df = df[(df.date >= LO) & (df.date <= HI)]
    df.to_parquet(f"{OUT}/rowsA_s5_{k:04d}.parquet", index=False)
    return k, len(df), df.row.value_counts().to_dict()


if __name__ == "__main__":
    con = duckdb.connect(HDB, read_only=True)
    tks = con.execute("SELECT DISTINCT ticker FROM bars WHERE universe <> 'index' ORDER BY 1").fetchdf().ticker.tolist(); con.close()
    if "--tickers" in sys.argv:
        tks = sys.argv[sys.argv.index("--tickers") + 1].split(",")
    else:
        for _f in glob.glob(f"{OUT}/rowsA_s5_*.parquet"): os.remove(_f)
    chunks = [(k, tks[i:i + 150]) for k, i in enumerate(range(0, len(tks), 150))]
    log("hist tickers", len(tks), "chunks", len(chunks))
    tot = {}
    with Pool(6) as pool:
        for j, (k, n, vc) in enumerate(pool.imap_unordered(work, chunks), 1):
            for r, x in vc.items(): tot[r] = tot.get(r, 0) + x
            if j % 10 == 0: log("chunk", j, tot)
    log("end hist", tot)
