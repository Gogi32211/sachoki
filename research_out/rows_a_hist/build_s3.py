"""ROWS_A_HIST stage 3 — 〰 FURIE ·12 / (32) / ·64 / ·128 / ×4 with backend/furie.attach_bars on the full daily close series,
tokens exactly as SuperchartPanel.jsx (FU_SYM + R² + ↑/↓ when |z| ≥ 2; ·128 also fu_x; ×4 = fu_x4 + ⚠U64). Copied from stage 2:
ROWS_A_HIST stage 2 — 🎬 მოქმედება (port of SuperchartPanel.jsx withDrama, causal) and 〰 RSI-C (rsi_coil.signals on the daily
RSI-14; the 1H / 4H washout tokens 〰🌊 / 〰🌊₄ need intraday RSI and are NOT built here → the plain '〰' token only, in BOTH eras so
the eras match). Same bars / output layout as build.py (rowsA_s3_*.parquet).
withDrama: needs ≥ 45 bars; t < 41 skipped; rv = v[t] / mean(v[t−20..t−1]); slide = 40-bar high / low − 1 ≥ 10 %;
  🎬2 (·RSI when RSI < 35) = slide ∧ low ≤ 1.03 × 20-bar low (before t) ∧ (VABS absorb ∈ {ABS, LOAD, SQ, BEST★, CLM, SC} ∨ rv ≥ 1.8)
  🎬3[↻][★][⚡] = spring: slide ∧ low < 10-bar low ∧ close > it ∧ close in the upper half; ★ = 🎬2 within the previous 5 bars, ⚡ = rv ≥ 1.8
  🎬4 = a second rv ≥ 1.8 day within 5 bars of the spring while its low holds · 🎬✗ = the spring low broken without a new spring.
VABS absorb columns (DB): sig_abs, load, sq, sig_best, sig_clm, sig_sc — the same flags the app's VABS row prints.
usage: backend/.venv/bin/python research_out/rows_a_hist/build_s2.py hist|prod"""
import os
for _v in ("VECLIB_MAXIMUM_THREADS", "OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS"):
    os.environ.setdefault(_v, "1")          # 6 worker processes × BLAS threads oversubscribed the CPU (~70× slower, 2026-11-29)

import os, sys, time
from multiprocessing import Pool
import numpy as np, pandas as pd, duckdb
H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H)); BK = f"{ROOT}/backend"
sys.path.insert(0, BK)
ERA = sys.argv[1]; assert ERA in ("hist", "prod")
DB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb" if ERA == "hist" else f"{ROOT}/data/studio_analytics.duckdb"
LO, HI = ("2004-01-02", "2021-12-31") if ERA == "hist" else ("2021-07-01", "2100-01-01")
OUT = os.environ.get("ROWSA_OUT") or (f"{ROOT}/research_out/cooccur_v3/data_extra/" + ("table_parts_hist" if ERA == "hist" else "table_parts"))
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
ABS_COLS = ("sig_abs", "load", "sq", "sig_best", "sig_clm", "sig_sc")


def _bars(tks):
    from studio.db import UNIVERSE_PRIORITY_SQL as UPS
    con = duckdb.connect(DB, read_only=True)
    try:
        have = {r[0] for r in con.execute("describe bars").fetchall()}
        ab = " OR ".join(f"COALESCE(CAST(b.{c} AS BOOLEAN), false)" for c in ABS_COLS if c in have) or "false"
        con.register("tk", pd.DataFrame({"ticker": tks}))
        return con.execute(f"""SELECT b.ticker, CAST(b.date AS VARCHAR)[:10] d, b.high h, b.low l, b.close c, b.volume v, b.rsi_14 rsi,
                                      ({ab}) absorb
                               FROM bars b JOIN tk USING (ticker) WHERE b.universe <> 'index'
                               QUALIFY row_number() OVER (PARTITION BY b.ticker, b.date ORDER BY {UPS}) = 1
                               ORDER BY b.ticker, b.date""").fetchdf()
    finally:
        con.close()


FU_SYM = {"-": "／", "L": "ℒ", "F": "〰", "H": "♨", "W": "∿", "J": "◎"}


def _fu(b, pre):
    f = b.get(pre)
    if not f: return None
    z = b.get(pre + "_z") or 0
    return f"{FU_SYM.get(f, f)}{b.get(pre + '_r2')}{('↑' if z > 0 else '↓') if abs(z) >= 2 else ''}"


def work(args):
    k, tks = args
    import logging; logging.disable(logging.WARNING)
    import furie
    B = _bars(tks); rows = []
    if ERA == "prod":
        sys.path.insert(0, H)
        import warm; B = warm.prepend(B)                                  # 3-year lake warm-up before the app DB start (warm.py)
    for tk, g in B.groupby("ticker", sort=False):
        g = g[np.isfinite(g.c.to_numpy(float))]
        res = [{"close": float(x)} for x in g.c.to_numpy(float)]; d = g.d.to_numpy()
        furie.attach_bars(res, tk)
        for t, b in enumerate(res):
            for pre, row in (("fu12", "〰 FURIE·12"), ("fu", "〰 FURIE"), ("fu64", "〰 FURIE·64"), ("fu2", "〰 FURIE·128")):
                x = _fu(b, pre)
                if x: rows.append((tk, d[t], row, x))
            if b.get("fu_x"): rows.append((tk, d[t], "〰 FURIE·128", b["fu_x"]))
            if b.get("fu_x4"):
                rows.append((tk, d[t], "〰 FURIE ×4", b["fu_x4"]))
                if b.get("fu_u64w"): rows.append((tk, d[t], "〰 FURIE ×4", "⚠U64"))
    df = pd.DataFrame(rows, columns=["ticker", "date", "row", "token"])
    df = df[(df.date >= LO) & (df.date <= HI)]
    df.to_parquet(f"{OUT}/rowsA_s3_{k:04d}.parquet", index=False)
    return k, len(df)


if __name__ == "__main__":
    con = duckdb.connect(DB, read_only=True)
    tks = con.execute("SELECT DISTINCT ticker FROM bars WHERE universe <> 'index' ORDER BY 1").fetchdf().ticker.tolist(); con.close()
    if "--tickers" in sys.argv: tks = sys.argv[sys.argv.index("--tickers") + 1].split(",")
    import glob as _g
    if "--tickers" not in sys.argv:
        for _f in _g.glob(f"{OUT}/rowsA_s3_*.parquet"): os.remove(_f)               # own parts only (chunk count may change)
    chunks = [(k, tks[i:i + 150]) for k, i in enumerate(range(0, len(tks), 150))]
    log(ERA, "tickers", len(tks)); os.makedirs(OUT, exist_ok=True); tot = 0
    with Pool(6) as p:
        for k, n in p.imap_unordered(work, chunks):
            tot += n
            if k % 10 == 0: log("chunk", k, "total", tot)
    log("end", ERA, tot)
