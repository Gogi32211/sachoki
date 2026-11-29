"""ROWS_A_HIST — 20-year (and prod) history for Superchart TABLE rows that had none (user 2026-11-29: "yvela signalis baza unda
avagot 20 wliani … ki, daiwye jgufi A-it"). Each row is rebuilt with the APP'S OWN backend function on the ticker's full daily
series, and tokenised exactly like SuperchartPanel.jsx getSigs:
  📦 BOX         box_range.compute(h, l, c)              → `${box_pos}⅓${box_first ? '★' : ''}`
  🏛 TR          tr_range.compute(h, l, c)               → tr_ev list, else `${phase} ${~}${↑↓→}${pos}`, else `E ${type}`, else `${wait}…`
  🏛 ფაზა·ტიპი   tr_range (same)                         → `${tr_phase}${tr_type ? ' ' + tr_type : ''}`
  🕯 W2          wick2.compute + compute_uwr             → `${wk2}${wk2_pos}`, '⤒R'
  WICK          wick_engine.compute_wick (main defaults) → WC↑ WC↓ WP↑ WP↓
  89↺           ema_reclaim.flags (≥ 200 bars of history) → '89↺'
Bars: one row per (ticker, date) (app universe priority), hist = the 20-year DB (2003-09 → 2021-12), prod = the app DB (2021-05 →).
Output: research_out/cooccur_v3/data_extra/table_parts_hist/rowsA_s1_*.parquet (hist, dates 2004-01-02 … 2021-12-31) and
table_parts/rowsA_s1_*.parquet (prod, dates ≥ 2021-07-01) — the (ticker, date, row, token) parts N0.3 reads.
usage (repo root): backend/.venv/bin/python research_out/rows_a_hist/build.py hist|prod [--tickers A,B]"""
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


def _bars(tks):
    from studio.db import UNIVERSE_PRIORITY_SQL as UPS
    con = duckdb.connect(DB, read_only=True)
    try:
        con.register("tk", pd.DataFrame({"ticker": tks}))
        return con.execute(f"""SELECT b.ticker, CAST(b.date AS VARCHAR)[:10] d, b.open o, b.high h, b.low l, b.close c, b.volume v
                               FROM bars b JOIN tk USING (ticker) WHERE b.universe <> 'index'
                               QUALIFY row_number() OVER (PARTITION BY b.ticker, b.date ORDER BY {UPS}) = 1
                               ORDER BY b.ticker, b.date""").fetchdf()
    finally:
        con.close()


def _tokens(tk, g):
    import box_range, tr_range, wick2, ema_reclaim
    from wick_engine import compute_wick
    o, h, l, c = (g[k].to_numpy(float) for k in "ohlc"); d = g.d.to_numpy()
    out = []
    add = lambda i, row, tok: out.append((tk, d[i], row, tok))
    for i, x in enumerate(box_range.compute(h, l, c)):
        if x and x.get("box_pos"): add(i, "📦 BOX", f"{x['box_pos']}⅓{'★' if x.get('box_first') else ''}")
    for i, x in enumerate(tr_range.compute(h, l, c)):
        if not x: continue
        ev = x.get("tr_ev") or []
        if ev:
            for e in ev: add(i, "🏛 TR", str(e))
        elif x.get("tr_dir"):
            arrow = "↑" if x["tr_dir"] == "UP" else "↓" if x["tr_dir"] == "DOWN" else "→"
            add(i, "🏛 TR", f"{(x.get('tr_phase') + ' ') if x.get('tr_phase') else ''}{'~' if x.get('tr_kind') == 'DRIFT' else ''}{arrow}{x.get('tr_pos')}")
        elif x.get("tr_phase") == "E" and x.get("tr_type"):
            add(i, "🏛 TR", f"E {x['tr_type']}")
        elif x.get("tr_wait"):
            add(i, "🏛 TR", f"{x['tr_wait']}…")
        if x.get("tr_phase"):
            add(i, "🏛 ფაზა·ტიპი", f"{x['tr_phase']}{(' ' + x['tr_type']) if x.get('tr_type') else ''}")
    for i, x in enumerate(wick2.compute(o, h, l, c)):
        if x: add(i, "🕯 W2", f"{x['wk2']}{x['wk2_pos']}")
    for i, x in enumerate(wick2.compute_uwr(o, h, l, c)):
        if x: add(i, "🕯 W2", "⤒R")
    W = compute_wick(pd.DataFrame({"open": o, "high": h, "low": l, "close": c}))
    for col, lbl in (("WICK_BULL_CONFIRM", "WC↑"), ("WICK_BEAR_CONFIRM", "WC↓"), ("WICK_BULL_PATTERN", "WP↑"), ("WICK_BEAR_PATTERN", "WP↓")):
        for i in np.flatnonzero(W[col].fillna(False).to_numpy(bool)): add(i, "WICK", lbl)
    if len(g) >= 200:
        pos = {x: i for i, x in enumerate(d)}
        for x in ema_reclaim.flags(d, l, c): add(pos[x], "89↺", "89↺")
    return out


def work(args):
    k, tks = args
    import logging; logging.disable(logging.WARNING)
    B = _bars(tks); rows = []
    if ERA == "prod":
        sys.path.insert(0, H)
        import warm; B = warm.prepend(B)                                  # 3-year lake warm-up before the app DB start (warm.py)
    for tk, g in B.groupby("ticker", sort=False):
        try:
            rows += _tokens(tk, g.reset_index(drop=True))
        except Exception as e:
            print("  skip", tk, str(e)[:80], flush=True)
    df = pd.DataFrame(rows, columns=["ticker", "date", "row", "token"])
    df = df[(df.date >= LO) & (df.date <= HI)]
    df.to_parquet(f"{OUT}/rowsA_s1_{k:04d}.parquet", index=False)
    return k, len(df), len(tks)


if __name__ == "__main__":
    con = duckdb.connect(DB, read_only=True)
    tks = con.execute("SELECT DISTINCT ticker FROM bars WHERE universe <> 'index' ORDER BY 1").fetchdf().ticker.tolist(); con.close()
    if "--tickers" in sys.argv:
        tks = sys.argv[sys.argv.index("--tickers") + 1].split(",")
    import glob as _g
    if "--tickers" not in sys.argv:
        for _f in _g.glob(f"{OUT}/rowsA_s1_*.parquet"): os.remove(_f)               # own parts only (chunk count may change)
    chunks = [(k, tks[i:i + 150]) for k, i in enumerate(range(0, len(tks), 150))]
    log(ERA, "tickers", len(tks), "chunks", len(chunks))
    os.makedirs(OUT, exist_ok=True)
    with Pool(6) as p:
        tot = 0
        for k, n, nt in p.imap_unordered(work, chunks):
            tot += n
            if k % 10 == 0: log("chunk", k, "tokens", n, "total", tot)
    log("end", ERA, "tokens", tot)
