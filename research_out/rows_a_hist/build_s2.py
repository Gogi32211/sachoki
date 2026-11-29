"""ROWS_A_HIST stage 2 — 🎬 მოქმედება (port of SuperchartPanel.jsx withDrama, causal) and 〰 RSI-C (rsi_coil.signals on the daily
RSI-14; the 1H / 4H washout tokens 〰🌊 / 〰🌊₄ need intraday RSI and are NOT built here → the plain '〰' token only, in BOTH eras so
the eras match). Same bars / output layout as build.py (rowsA_s2_*.parquet).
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


def drama(h, l, c, v, rsi, absorb):
    n = len(c); out = [[] for _ in range(n)]
    if n < 45: return out
    last_exh = -99; spr = None
    for t in range(41, n):
        vs = v[t - 20:t].sum(); rv = v[t] / (vs / 20) if vs > 0 else 0.0
        hh = h[t - 40:t + 1].max(); m20 = l[t - 20:t].min(); m10 = l[t - 10:t].min()
        slide = hh / l[t] - 1 >= 0.10
        acts = []; is_spring = slide and l[t] < m10 and c[t] > m10 and h[t] > l[t] and (c[t] - l[t]) / (h[t] - l[t]) >= 0.5
        re = False
        if spr is not None and t - spr["i"] <= 5:
            if l[t] < spr["lo"]:
                if is_spring: re = True
                else: acts.append("🎬✗")
                spr = None
            elif rv >= 1.8 and not spr["ans"]:
                acts.append("🎬4"); spr["ans"] = True
        else:
            spr = None
        prev_exh = last_exh
        if slide and l[t] <= m20 * 1.03 and (absorb[t] or rv >= 1.8):
            acts.append("🎬2·RSI" if (rsi[t] if np.isfinite(rsi[t]) else 50) < 35 else "🎬2"); last_exh = t
        if is_spring:
            acts.append(f"🎬3{'↻' if re else ''}{'★' if prev_exh >= t - 5 else ''}{'⚡' if rv >= 1.8 else ''}")
            spr = {"i": t, "lo": l[t], "ans": False}
        out[t] = acts
    return out


def work(args):
    k, tks = args
    import logging; logging.disable(logging.WARNING)
    import rsi_coil
    B = _bars(tks); rows = []
    for tk, g in B.groupby("ticker", sort=False):
        d = g.d.to_numpy(); h, l, c, v, r = (g[x].to_numpy(float) for x in ("h", "l", "c", "v", "rsi"))
        if np.isnan(h).any() or np.isnan(l).any() or np.isnan(c).any():
            ok = np.isfinite(h) & np.isfinite(l) & np.isfinite(c); d, h, l, c, v, r = d[ok], h[ok], l[ok], c[ok], v[ok], r[ok]; ab = g.absorb.to_numpy(bool)[ok]
        else:
            ab = g.absorb.to_numpy(bool)
        v = np.nan_to_num(v)
        for t, acts in enumerate(drama(h, l, c, v, r, ab)):
            for a in acts: rows.append((tk, d[t], "🎬 მოქმედება", a))
        for t, _ in rsi_coil.signals(r): rows.append((tk, d[t], "〰 RSI-C", "〰"))
    df = pd.DataFrame(rows, columns=["ticker", "date", "row", "token"])
    df = df[(df.date >= LO) & (df.date <= HI)]
    df.to_parquet(f"{OUT}/rowsA_s2_{k:04d}.parquet", index=False)
    return k, len(df)


if __name__ == "__main__":
    con = duckdb.connect(DB, read_only=True)
    tks = con.execute("SELECT DISTINCT ticker FROM bars WHERE universe <> 'index' ORDER BY 1").fetchdf().ticker.tolist(); con.close()
    if "--tickers" in sys.argv: tks = sys.argv[sys.argv.index("--tickers") + 1].split(",")
    import glob as _g
    if "--tickers" not in sys.argv:
        for _f in _g.glob(f"{OUT}/rowsA_s2_*.parquet"): os.remove(_f)               # own parts only (chunk count may change)
    chunks = [(k, tks[i:i + 150]) for k, i in enumerate(range(0, len(tks), 150))]
    log(ERA, "tickers", len(tks)); os.makedirs(OUT, exist_ok=True); tot = 0
    with Pool(6) as p:
        for k, n in p.imap_unordered(work, chunks):
            tot += n
            if k % 10 == 0: log("chunk", k, "total", tot)
    log("end", ERA, tot)
