"""📶 TC nightly store → data/tc_signals.parquet (+ .meta.json): every ticker's Webull/Trading Central events,
daily (tc_bull / tc_bear) and weekly (tc_bull_w / tc_bear_w, stamped on the week's last trading day).
Rows only where something fired. The Superchart reads it through tc_events.attach_bars when it covers the
ticker's last bar; the TC co-occurrence study reads it directly. Ticker chunks across 6 worker processes,
each with its own read-only DuckDB connection; atomic replace.
"""
from __future__ import annotations
import os, sys, json, time
from concurrent.futures import ProcessPoolExecutor
HERE = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, HERE); os.chdir(HERE)
DATA = os.path.join(os.path.dirname(HERE), "data")
OUT = os.path.join(DATA, "tc_signals.parquet"); META = os.path.join(DATA, "tc_signals.meta.json")


def _work(tickers):
    import duckdb, pandas as pd
    from studio.paths import db_path
    import tc_events as TC
    con = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    ph = ", ".join("?" * len(tickers))
    D = con.execute(f"""WITH r AS (SELECT ticker, date, open, high, low, close, volume,
            row_number() OVER (PARTITION BY ticker, date ORDER BY universe) rn FROM bars WHERE universe <> 'index' AND ticker IN ({ph}))
        SELECT ticker, CAST(date AS VARCHAR)[:10] d, open, high, low, close, volume FROM r WHERE rn = 1 ORDER BY ticker, d""", tickers).fetchdf()
    con.close()
    rows = []
    for tk, g in D.groupby("ticker", sort=False):
        try:
            m = TC.events_frame(g.d.to_numpy(), g.open.to_numpy(), g.high.to_numpy(), g.low.to_numpy(), g.close.to_numpy(), g.volume.to_numpy())
        except Exception:
            continue
        for d, (a, b, cw, dw) in m.items():
            rows.append((tk, d, " ".join(a), " ".join(b), " ".join(cw), " ".join(dw)))
    return rows, (D.d.max() if len(D) else None)


def main():
    import duckdb, pandas as pd
    from studio.paths import db_path
    t0 = time.time()
    con = duckdb.connect(db_path("studio_analytics.duckdb"), read_only=True)
    tickers = [r[0] for r in con.execute("SELECT DISTINCT ticker FROM bars WHERE universe <> 'index' ORDER BY 1").fetchall()]
    con.close()
    chunks = [tickers[i:i + 100] for i in range(0, len(tickers), 100)]
    rows = []; as_of = None
    with ProcessPoolExecutor(max_workers=6) as ex:
        for i, (r, mx) in enumerate(ex.map(_work, chunks), 1):
            rows += r
            if mx and (as_of is None or mx > as_of): as_of = mx
            if i % 10 == 0:
                print(f"[{time.time()-t0:5.0f}s] chunk {i}/{len(chunks)} rows {len(rows)}", flush=True)
    df = pd.DataFrame(rows, columns=["ticker", "date", "tc_bull", "tc_bear", "tc_bull_w", "tc_bear_w"])
    tmp = OUT + ".tmp"; df.to_parquet(tmp, index=False); os.replace(tmp, OUT)
    json.dump({"as_of": as_of, "built_at": time.strftime("%Y-%m-%d %H:%M:%S"), "rows": len(df), "tickers": len(tickers)}, open(META, "w"))
    print(f"[{time.time()-t0:5.0f}s] saved {len(df)} rows ({df.ticker.nunique()} tickers, as_of {as_of}) → {OUT}", flush=True)


if __name__ == "__main__":
    main()
