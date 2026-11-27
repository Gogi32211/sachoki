"""hist_build/run_turn_rowseq.py — TURN·58 / ⟲ROW / TOP·58 on the 20-year DB (2004-2021): turn_rowseq_build.py UNCHANGED in
logic (the Superchart's own JS via runner.mjs), pointed at the 20-year inputs the way run_store.py points the store builders.

What is swapped for the 20-year run (everything else is the production code path):
  bars        → studio_analytics_hist.duckdb, with buy_score from data/hist/score_hist_part*.parquet (the hist DB's own
                buy_score column is empty — same join build_table_marks --hist uses)
  stores      → data/hist/{lbal,lvx,ovdmap,pv_multi,shapectx,vol7,vol_echo}_signals.parquet + anatomy_signals.parquet
  ▲4H / △1H   → hist_4h / hist_1h.duckdb (same live REV rule)
  EDGE codes  → data/hist/edge_codes_hist.parquet (already collapsed same-day chips) through the same CODE·Nd ageing loop
  PT5/PT9     → NOT built on 20 years: pt*_strong = False (rows that use it under-fire in 2004-21 — stated, not hidden)
usage (from backend/): nice -n 10 .venv/bin/python hist_build/run_turn_rowseq.py <k> <n>
→ research_out/cooccur_v3/data_extra/turn_rowseq_hist20_s<k>.parquet (sessions 2004-01-02 →, warm-up from 2003-10-01)
"""
import os, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); BK = os.path.dirname(HERE)
sys.path.insert(0, BK); os.chdir(BK)
import pandas as pd
import studio.paths as P
PROD_DATA = P.DATA_DIR
HIST_DIR = os.path.join(PROD_DATA, "hist")
HDB = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/studio_analytics_hist.duckdb"
HI = "/Volumes/QUANT_RESEARCH/source_data/hist_1d/intraday"
INTRA = {"15m": f"{HI}/hist_15m.duckdb", "1h": f"{HI}/hist_1h.duckdb", "4h": f"{HI}/hist_4h.duckdb"}
FROM = "2003-10-01"
k, n = int(sys.argv[1]), int(sys.argv[2])
OUT = os.path.join(os.path.dirname(BK), "research_out", "cooccur_v3", "data_extra", f"turn_rowseq_hist20_s{k}.parquet")
_db0 = P.db_path
P.ANALYTICS_DB = HDB
P.DATA_DIR = HIST_DIR


def _db(name):
    nm = str(name).replace("studio_", "").replace(".duckdb", "")
    if nm in INTRA:
        return INTRA[nm]
    if nm in ("analytics", "studio_analytics"):
        return HDB
    return _db0(name)


P.db_path = _db
import duckdb
SPILL = "/Volumes/QUANT_RESEARCH/tmp_duckdb_hist"
os.makedirs(SPILL, exist_ok=True)
_connect0 = duckdb.connect


def _connect(*a, **kw):
    if a and str(a[0]) == HDB:                      # bars = hist bars + 20-year buy_score (a temp view on an in-memory DB)
        con = _connect0()
        con.execute(f"ATTACH '{HDB}' AS h (READ_ONLY)")
        con.execute(f"create temp table sc as select ticker, cast(date as varchar)[:10] d, any_value(buy_score) buy_score "
                    f"from read_parquet('{HIST_DIR}/score_hist_part*.parquet') group by 1, 2")
        con.execute("create temp view bars as select b.* exclude (buy_score), s.buy_score from h.bars b "
                    "left join sc s on s.ticker = b.ticker and s.d = cast(b.date as varchar)[:10]")
    else:
        con = _connect0(*a, **kw)
    for s in (f"SET temp_directory='{SPILL}'", "SET memory_limit='6GB'", "SET preserve_insertion_order=false"):
        try:
            con.execute(s)
        except Exception:
            pass
    return con


duckdb.connect = _connect

# EDGE chips: a per-ticker frame of every bar date with one bool column per collapsed code (the build ages them 1..5 days)
import edge_replay as ER
_c = _connect0()
_codes = sorted({c for (s,) in _c.execute(f"select distinct codes from '{HIST_DIR}/edge_codes_hist.parquet'").fetchall()
                 for c in (s or "").split() if c})


def _frame(months, floor):
    c = _connect0(); c.execute(f"ATTACH '{HDB}' AS h (READ_ONLY)")
    tks = [r[0] for r in c.execute(f"SELECT DISTINCT ticker FROM h.bars WHERE date >= '{FROM}' AND universe <> 'index' "
                                   "ORDER BY 1").fetchall()][k::n]
    c.register("tkv", pd.DataFrame({"ticker": tks}))
    cols = ", ".join(f"coalesce(list_contains(string_split(e.codes, ' '), '{x}'), false) \"c::{x}\"" for x in _codes)
    df = c.execute(f"""select b.ticker, b.d date, {cols} from
          (select distinct ticker, cast(date as varchar)[:10] d from h.bars join tkv using (ticker)
           where date >= '{FROM}' and universe <> 'index') b
          left join '{HIST_DIR}/edge_codes_hist.parquet' e on e.ticker = b.ticker and e.d = b.d order by 1, 2""").fetchdf()
    return {t: g.reset_index(drop=True) for t, g in df.groupby("ticker", sort=False)}, None


ER._frame = _frame
ER.DISPLAY_SETUPS = [(x, f"c::{x}") for x in _codes]
ER.MINED_DISPLAY = []
ER._collapse_codes = lambda codes: list(codes)

for fam in ("pt5", "pt9"):                          # PT5/PT9 were never built on 20 years → empty (strong = False)
    f = os.path.join(HIST_DIR, f"{fam}_signals.parquet")
    if not os.path.exists(f):
        pd.DataFrame({"ticker": pd.Series(dtype=str), "date": pd.Series(dtype=str), "pt_class": pd.Series(dtype=str)}).to_parquet(f)

t0 = time.time()
sys.argv = ["turn_rowseq_build.py", "--history", OUT, "--from", FROM, "--shard", f"{k}/{n}", "--chunk", "60"]
import turn_rowseq_build as T
T.main()
print(f"[turn_rowseq hist shard {k}/{n}] done in {time.time() - t0:.0f}s → {OUT}", flush=True)
