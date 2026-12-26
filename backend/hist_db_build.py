"""Build the SEPARATE 20-year 1D studio DB (2026-10-25, user: "chveni DB baza … 20 wlamde Sevavsot", level B; choices:
separate DB, current + delisted names).

Source: research_out/hist_1d_v1 bars_hist.parquet (Massive grouped daily 2003-09..2021-12, split-adjusted, CS + ADRC +
name-classified delisted, symbol reuse split into "SYM~k" series). Only series with >= 60 liquid days (close >= 8,
close x avg_vol_20d >= 3e6) are built.

Every row goes through the EXACT production path: main.api_bar_signals(_df=<local OHLCV>) → incremental_delta.
_bar_to_db_row → the same bool / numeric coercion → enricher.enrich_universe → prebreak v2/v3 → composite_vol.
universe = 'hist' for every row; ticker = the series id (SYM or SYM~k).

Target: /Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb — the production DB is opened
read-only for its schema only and is never written. Phases (each resumable):
  compute  — per series → stage/<series>.parquet (skips existing), N worker processes
  load     — create the DB with the production `bars` schema, insert all stage files
  enrich   — child process with STUDIO_DB_PATH=<hist DB>: enrich_universe('hist') + prebreak + composite_vol
usage: .venv/bin/python hist_db_build.py [compute|load|enrich|all] [--workers 5] [--limit N]
"""
from __future__ import annotations

import os, sys, time, json, subprocess
from multiprocessing import Pool

import numpy as np
import pandas as pd

# env overrides (2026-10-29): the same build for the 2022-26 survivor DB —
#   HDB_DIR=/Volumes/QUANT_RESEARCH/source_data/surv_1d HDB_INPUT=bars_surv.parquet HDB_TARGET=studio_analytics_surv.duckdb HDB_UNIVERSE=surv
HD = os.environ.get("HDB_DIR", "/Volumes/QUANT_RESEARCH/source_data/hist_1d")
HIST = f"{HD}/{os.environ.get('HDB_INPUT', 'bars_hist.parquet')}"
STAGE = f"{HD}/stage"
TARGET = f"{HD}/{os.environ.get('HDB_TARGET', 'studio_analytics_hist.duckdb')}"
LOG = f"{HD}/build_log.jsonl"
UNI = os.environ.get("HDB_UNIVERSE", "hist")


def _schema():
    import duckdb
    from studio.paths import ANALYTICS_DB
    c = duckdb.connect(ANALYTICS_DB, read_only=True)
    try:
        s = c.execute("DESCRIBE bars").fetchdf()
    finally:
        c.close()
    num_types = ("DOUBLE", "FLOAT", "REAL", "BIGINT", "INTEGER", "SMALLINT", "TINYINT", "HUGEINT", "DECIMAL")
    return (set(s.column_name), {r.column_name for r in s.itertuples() if any(t in str(r.column_type).upper() for t in num_types)})


_W: dict = {}


def _init(db_cols, num_cols):
    import logging
    logging.disable(logging.WARNING)
    import main  # noqa: F401  (heavy import once per worker)
    import analytics.fav_row as _fav                   # ★ chart-only row: no bars column holds it, but its first call reads the whole lake
    _fav.attach_bars = lambda *a, **k: None            # (~80 s and 7 GB per worker). Checked 2026-12-26: rows identical without it
    from studio.importer import _DB_BOOL_COLS
    _W.update(main=main, db_cols=db_cols, num_cols=num_cols, bool_cols=set(_DB_BOOL_COLS))


def _one(task):
    series, sym, d, o, h, l, c, v = task
    out = f"{STAGE}/{series}.parquet"
    if os.path.exists(out):
        return series, "skip", 0, 0.0
    t0 = time.time()
    try:
        from studio.incremental_delta import _bar_to_db_row
        df = pd.DataFrame({"open": o, "high": h, "low": l, "close": c, "volume": v},
                          index=pd.to_datetime(d).tz_localize("UTC"))
        bars = _W["main"].api_bar_signals(sym, tf="1d", bars=len(df), universe=UNI, _df=df)
        rows = [_bar_to_db_row(series, b, UNI, _W["db_cols"]) for b in bars]
        R = pd.DataFrame(rows)
        R["date"] = pd.to_datetime(R["date"]).dt.date
        for col in R.columns:
            if col in _W["bool_cols"]:
                R[col] = pd.to_numeric(R[col], errors="coerce").fillna(0).astype("int8")
            elif col in _W["num_cols"]:
                R[col] = pd.to_numeric(R[col], errors="coerce")
            elif R[col].dtype == object:
                R[col] = R[col].map(lambda x: None if x is None or (isinstance(x, float) and x != x) else str(x))
        R.to_parquet(out + ".tmp", index=False); os.replace(out + ".tmp", out)
        if not _W.get("frozen"):                       # the first call fills main's caches (multi-million-key sets); without this
            import gc                                  # every later garbage collection walks them again (~40 % of the time)
            gc.collect(); gc.freeze(); _W["frozen"] = True
        return series, "ok", len(R), time.time() - t0
    except Exception as e:  # keep going; the log names the failures
        return series, f"ERR {type(e).__name__}: {str(e)[:120]}", 0, time.time() - t0


def compute(workers=5, limit=None):
    os.makedirs(STAGE, exist_ok=True)
    B = pd.read_parquet(HIST, columns=["ticker", "sym", "d", "open", "high", "low", "close", "volume", "avg_vol_20d"])
    liq = (B.close >= 8) & (B.close * B.avg_vol_20d >= 3e6)
    keep = liq.groupby(B.ticker).sum(); keep = set(keep.index[keep >= 60])
    B = B[B.ticker.isin(keep)].sort_values(["ticker", "d"])
    sizes = B.groupby("ticker").size().sort_values(ascending=False)
    order = list(sizes.index)[: limit or None]
    G = {t: g for t, g in B.groupby("ticker", sort=False)}
    tasks = [(t, G[t].sym.iat[0], G[t].d.to_numpy(), *(G[t][x].to_numpy(float) for x in ("open", "high", "low", "close", "volume")))
             for t in order]
    del B, G
    db_cols, num_cols = _schema()
    t0 = time.time(); st = {"ok": 0, "skip": 0, "err": 0}; rows = 0
    if os.environ.get("HDB_FORK") == "1":              # one warm process, forked: main's caches (~1.5 GB) exist once instead of once per worker
        from multiprocessing import get_context
        _init(db_cols, num_cols)
        todo = [t for t in tasks if not os.path.exists(f"{STAGE}/{t[0]}.parquet")]
        if todo:
            r = _one(todo[-1]); print(f"warm-up {r[0]} {r[1]} {r[3]:.0f}s", flush=True)
            assert r[1] == "ok" and _W.get("frozen"), r
        pool_ = get_context("fork").Pool(workers)
    else:
        pool_ = Pool(workers, initializer=_init, initargs=(db_cols, num_cols))
    with pool_ as pool, open(LOG, "a") as lg:
        for k, (series, s, nrow, sec) in enumerate(pool.imap_unordered(_one, tasks, chunksize=1)):
            key = "ok" if s == "ok" else "skip" if s == "skip" else "err"; st[key] += 1; rows += nrow
            lg.write(json.dumps({"series": series, "status": s, "rows": nrow, "sec": round(sec, 1)}) + "\n"); lg.flush()
            if k % 50 == 0 or key == "err":
                el = time.time() - t0; done = st["ok"] + st["err"]
                eta = el / max(done, 1) * (len(tasks) - k - 1) / 3600 if done else 0
                print(f"[{el/60:6.1f} min] {k+1}/{len(tasks)} {st} rows {rows:,} eta {eta:.1f} h  last {series} {s}", flush=True)
    print("compute done", st, f"{(time.time()-t0)/3600:.2f} h")


def load():
    import duckdb, glob
    from studio.paths import ANALYTICS_DB
    files = sorted(glob.glob(f"{STAGE}/*.parquet"))
    if os.path.exists(TARGET):
        os.replace(TARGET, TARGET + ".prev")
    c = duckdb.connect(TARGET)
    c.execute(f"ATTACH '{ANALYTICS_DB}' AS prod (READ_ONLY)")
    c.execute("CREATE TABLE bars AS SELECT * FROM prod.bars LIMIT 0")
    c.execute("DETACH prod")
    cols = [r[0] for r in c.execute("DESCRIBE bars").fetchall()]
    t0 = time.time(); off = 0
    for k in range(0, len(files), 200):
        chunk = files[k:k + 200]
        lst = "[" + ",".join(f"'{f}'" for f in chunk) + "]"
        src = c.execute(f"DESCRIBE SELECT * FROM read_parquet({lst}, union_by_name=true)").fetchall()
        have = [r[0] for r in src if r[0] in cols and r[0] != "id"]
        cl = ", ".join(f'"{x}"' for x in have)
        c.execute(f"""INSERT INTO bars (id, {cl}) SELECT row_number() OVER () + {off}, {cl}
                      FROM read_parquet({lst}, union_by_name=true)""")
        off = c.execute("SELECT max(id) FROM bars").fetchone()[0]
        print(f"[{time.time()-t0:5.0f}s] loaded {k+len(chunk)}/{len(files)} files, rows {off:,}", flush=True)
    c.close(); print("load done", TARGET)


def enrich():
    env = dict(os.environ, STUDIO_DB_PATH=TARGET)
    code = ("import logging; logging.basicConfig(level=logging.INFO);"
            "from studio.enricher import enrich_universe; print(enrich_universe(universe='" + UNI + "', max_workers=1));"
            "from prebreak_v2 import apply_prebreak_v2; apply_prebreak_v2(None);"
            "from prebreak_v3 import apply_prebreak_v3; apply_prebreak_v3(None);"
            "from studio.composite_vol import apply_composite_vol; apply_composite_vol(None); print('enrich done')")
    # universe=None = the whole table: every row of the hist DB is 'hist', and these helpers whitelist only the
    # three production universes
    subprocess.run([sys.executable, "-c", code], env=env, cwd=os.path.dirname(os.path.abspath(__file__)), check=True)


if __name__ == "__main__":
    a = sys.argv[1:] or ["all"]
    w = int(a[a.index("--workers") + 1]) if "--workers" in a else 5
    lim = int(a[a.index("--limit") + 1]) if "--limit" in a else None
    ph = a[0]
    if ph in ("compute", "all"): compute(w, lim)
    if ph in ("load", "all"): load()
    if ph in ("enrich", "all"): enrich()
