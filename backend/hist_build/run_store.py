"""hist_build/run_store.py — run an app display-store builder UNCHANGED on the 20-year research DB (2003-09 → 2021-12).

The builders bind `studio.paths.ANALYTICS_DB / DATA_DIR / db_path` at import; this runner points those at the 20-year 1D DB,
data/hist/ and the 20-year intraday stores BEFORE importing the builder, so the parquet + spec land in data/hist/ and the
production files are never touched. Inputs a builder reads from DATA_DIR other than its own outputs (e.g. sector_map.json)
are linked into data/hist/ from data/ (read-only use).
usage (from backend/):  nice -n 10 .venv/bin/python hist_build/run_store.py vol7|pv_multi|shape_ctx|vol_echo|lbal|mtf_rev
"""
import os, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); BK = os.path.dirname(HERE)
sys.path.insert(0, BK); os.chdir(BK)
import studio.paths as P
from hist_build import era
PROD_DATA = P.DATA_DIR
HIST_DIR = era.DIR; os.makedirs(HIST_DIR, exist_ok=True)
HDB = era.HDB
HI = era.HI
INTRA = {"15m": f"{HI}/hist_15m.duckdb", "1h": f"{HI}/hist_1h.duckdb", "4h": f"{HI}/hist_4h.duckdb"}
_db0 = P.db_path
P.ANALYTICS_DB = HDB
P.DATA_DIR = HIST_DIR


def _db(name):
    n = str(name).replace("studio_", "").replace(".duckdb", "")
    if n in INTRA:
        return INTRA[n]
    if n in ("analytics", "studio_analytics"):
        return HDB
    return _db0(name)


P.db_path = _db
import studio.db as sdb
sdb.tf_db_path = lambda tf, *a, **k: INTRA.get(tf) or (HDB if tf == "1d" else _db0(tf))
for f in ("sector_map.json",):                       # read-only inputs some builders take from DATA_DIR
    src, dst = os.path.join(PROD_DATA, f), os.path.join(HIST_DIR, f)
    if os.path.exists(src) and not os.path.exists(dst):
        os.symlink(src, dst)

name = sys.argv[1]
t0 = time.time()
# The 20-year 15m store (446 M bars) spills ~30+ GB during the L-code join: the internal disk has too little room
# (2026-11-27 first run: OOM at 26 GiB temp). Every DuckDB connection this run opens spills to the research SSD instead,
# under a fixed memory cap, without touching the builders' code.
import duckdb as _dk
SPILL = "/Volumes/QUANT_RESEARCH/tmp_duckdb_hist"
os.makedirs(SPILL, exist_ok=True)
_connect0 = _dk.connect


def _connect(*a, **k):
    con = _connect0(*a, **k)
    for s in (f"SET temp_directory='{SPILL}'", "SET memory_limit='8GB'", "SET preserve_insertion_order=false",
              "SET max_temp_directory_size='300GiB'"):
        try:
            con.execute(s)
        except Exception:
            pass
    return con


_dk.connect = _connect
if name == "vol7":
    import vol7_build as M
    print(M.build_standalone())
elif name in ("pv_multi", "shape_ctx", "vol_echo"):
    M = __import__(f"{name}_build")
    M.build()
elif name == "anatomy":                                # ▽△ (fill era only: data/hist/anatomy_signals.parquet came from HLRS_HIST_V1)
    assert era.FILL
    import anatomy_build as M
    M.build()
elif name == "lbal":                                   # L-BAL + LVX + OVD map + VOL7 from 15m / 1h / 1d (heavy)
    import lbal_build as M
    M.main()
else:
    raise SystemExit(f"unknown store {name}")
print(f"[{name}] done in {time.time() - t0:.0f}s → {HIST_DIR}")
