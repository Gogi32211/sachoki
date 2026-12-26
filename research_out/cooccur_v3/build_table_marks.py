"""Every Superchart TABLE row as per-bar tokens (2021-07..2026-10) — the rows V4 keys carry only in part, or not at all.
User 2026-11-02: "superchartis TABLE-shi ra signalebic aris yvela minda rom moxvdes … rac aklia yvelaferi chasvi".

Row registry = SuperchartPanel.jsx (BUILTIN_LAYOUTS order + add(...) rows). Each row is rebuilt with the APP'S OWN code or stored
columns, never a re-implementation:
  UDN★ V/all, L-VX, OVD, PV, SHAPE, VOL7, ECHO  → the store parquet through the store module's own _to_ui() (what the row reads)
  ▽△ (+ HL💪🏆 / LL💪🏆)                          → anat_hl.compute(ticker) (verdict, score, 💪, 🏆, HL, LL)
  BUY · UV3 · SCORE · ULTRA · β · v2 · V3 · rtb · Pf · Cat · RSI · CCI · W2 · AES · ACC-exit → DB bars columns
  ⚖️W        → evidence.parquet, ISO-week union of the day letters on the week's last trading day (evidence.py rule)
  💥15m      → v15_norms (O / M / C ratios, the cell's own thresholds) + the session-peak ladder <2.5 / 2.5-4 / 4-6 / ≥6
  🧩LS/LSG   → layer_score_hist.parquet (percentile bins)
  V4 score   → v4_signals.parquet v4_score_build (bins) · V5 → +1/−1 per bullish/bearish 📶 TC token (the row's own rule)
  523 (ACC)  → acc_events_v1.parquet events
Tokenizer for the stores: True booleans → field name, non-empty strings → field=value (space lists split), small integers
(≤ 12 distinct) → field=value; free text (*_text) and continuous numbers are left out.
NOT buildable (live-only / forward-only): 🏅 RANK, ⚖️ VRP, 💥30m/1H + 🔄30m/1H, TURN·58 / ⟲ROW / TOP·58 (store keeps 15 sessions),
CONF_ext, SEQ34, ⚡/🌱 run speed, 📌 pinned. Output: data_extra/table_marks.parquet (ticker, date, row, token).
usage: backend/.venv/bin/python research_out/cooccur_v3/build_table_marks.py"""
import os, sys, time
from multiprocessing import Pool
import numpy as np, pandas as pd, duckdb

H = os.path.dirname(os.path.abspath(__file__)); ROOT = os.path.dirname(os.path.dirname(H)); BK = f"{ROOT}/backend"
sys.path.insert(0, BK); os.chdir(BK)
OUT = f"{H}/data_extra"; FIRST = "2021-07-01"
# --hist (2026-11-27, user "mtel istoriaze avawyot"): the same rows on the 20-year build — stores from data/hist/ (built by
# backend/hist_build/run_store.py with the app's own builders), DB rows from the 20-year DB + the 20-year score parts, V4 bins
# from data/hist/v4_signals_hist.parquet, ▽△ from data/hist/anatomy_signals.parquet. studio.paths is pointed at the 20-year
# DB / data/hist before anything imports it (same patch as run_store). Rows without a 20-year source are skipped
# (⚖️W, 💥15m, 🧩LS/LSG, V5, 523). Output: data_extra/table_parts_hist/.
HIST = "--hist" in sys.argv
from hist_build import era                                  # HIST_ERA=fill → the symbols the app DB lacks, 2021-07 … 2025-12
HDB = era.HDB
DSRC = era.DIR if HIST else f"{ROOT}/data"
APPDB = HDB if HIST else f"{ROOT}/data/studio_analytics.duckdb"
if HIST:
    FIRST = era.LO if era.FILL else "2004-01-01"
    import studio.paths as _P
    _db0 = _P.db_path
    _P.ANALYTICS_DB = HDB; _P.DATA_DIR = DSRC
    _P.db_path = lambda n: HDB if str(n).replace("studio_", "").replace(".duckdb", "") in ("analytics", "studio_analytics") else _db0(n)
t0 = time.time(); log = lambda *a: print(f"[{time.time()-t0:6.0f}s]", *a, flush=True)
STORES = [("UDN★", "lbal_signals", "lbal_store"), ("L-VX", "lvx_signals", "lvx_store"), ("OVD", "ovdmap_signals", "ovdmap_store"),
          ("PV", "pv_multi_signals", "pv_multi_store"), ("SHAPE", "shapectx_signals", "shapectx_store"), ("VOL7", "vol7_signals", "vol7_store"),
          ("ECHO", "vol_echo_signals", "vol_echo_store")]
# integers the rows actually print (VOL7 M·σ, trans; L-VX tier / lv; SHAPE grade; ECHO counts; OVD event k) — the store's
# helper counters (lbal_n_*, *_n15 …) are not shown and are left out
INT_SHOWN = {"vol7_mr", "vol7_sg", "vol7_trans", "lvx_tier", "lvx_lv15", "lvx_lv1h", "shape_grade", "ve_rel_n", "ve_qn", "ve_rn",
             "ovdmap_event_k", "shape_cl_fam"}
PARTS = era.TABLE if HIST else f"{OUT}/table_parts"
SKIP_FIELDS = ("_text", "_top", "_bot", "_ratio", "_vr", "_pos20", "_rsi", "_rv_", "_handoff", "_reclaim", "_prior_move", "_bars")


def _tok_store(args):
    row, name, modname, tks = args
    import importlib
    mod = importlib.import_module(f"studio.{modname}")
    c = duckdb.connect(); c.register("tk", pd.DataFrame({"ticker": tks}))
    recs = c.execute(f"select s.* from '{DSRC}/{name}.parquet' s join tk using (ticker) where cast(s.date as varchar) >= '{FIRST}'").fetchdf().to_dict("records")
    out = []
    for r in recs:
        u = mod._to_ui(r)
        t, d = r["ticker"], str(r["date"])[:10]
        for k, v in u.items():
            if v is None or any(s in k for s in SKIP_FIELDS) or k in ("lbal", "lvx", "ovdmap", "pv", "vol7", "ve"):
                continue
            if isinstance(v, (bool, np.bool_)):
                if v:
                    out.append((t, d, row, k))
            elif isinstance(v, str):
                if v.strip():
                    for x in (v.split() if k.endswith(("_tokens", "_marks", "_legs")) else [v]):
                        out.append((t, d, row, f"{k}={x}"))
            elif isinstance(v, (int, np.integer)) and k in INT_SHOWN:
                out.append((t, d, row, f"{k}={int(v)}"))
        if row == "UDN★":                                     # the cell itself: "N·U+" (V) and the all-bars twin
            if u.get("lbal_udn"):
                out.append((t, d, row, f"V {u['lbal_udn']}·{u.get('lbal_udn_c', '')}+"))
            if u.get("lbal_all_udn"):
                out.append((t, d, row, f"all {u['lbal_all_udn']}·{u.get('lbal_all_udn_c', '')}+"))
    return out


def stores():
    c = duckdb.connect()
    for row, name, mod in STORES:
        tks = [r[0] for r in c.execute(f"select distinct ticker from '{DSRC}/{name}.parquet' order by 1").fetchall()]
        chunks = [(row, name, mod, tks[i:i + 100]) for i in range(0, len(tks), 100)]
        n = 0
        with Pool(6) as p:
            for k, o in enumerate(p.imap_unordered(_tok_store, chunks)):
                pd.DataFrame(o, columns=["ticker", "date", "row", "token"]).to_parquet(f"{PARTS}/store_{name}_{k:04d}.parquet", index=False); n += len(o)
        log(row, f"tickers {len(tks):,}", f"tokens {n:,}")
    return []


_HB = None


def _hist_bench():
    """20-year SPY + sector ETFs from the 20-year DB's index rows (etf_px.parquet starts 2021-07) — same frame shape as anat_hl._bench."""
    global _HB
    if _HB is None:
        import json
        c = duckdb.connect(era.INDEX_HDB, read_only=True)
        Z = c.execute("SELECT ticker, CAST(date AS VARCHAR)[:10] d, any_value(close) c FROM bars WHERE universe = 'index' AND ticker IN "
                      "('SPY','XLC','XLY','XLP','XLE','XLF','XLV','XLI','XLB','XLRE','XLK','XLU') GROUP BY 1, 2").fetchdf(); c.close()
        if era.FILL: Z = era.index_closes(Z)
        _HB = (Z.pivot(index="d", columns="ticker", values="c").sort_index(), json.load(open(f"{ROOT}/data/sector_map.json")))
    return _HB


def _anat(tk):
    import anat_hl
    if HIST:
        anat_hl._bench = _hist_bench
    try:
        m = anat_hl.compute(tk)
    except Exception:
        return []
    out = []
    for d, f in m.items():
        if d < FIRST:
            continue
        v = f.get("anat_v")
        if v:
            out.append((tk, d, "▽△", f"v={v}"))
            s = f.get("anat_s")
            if s is not None:
                out.append((tk, d, "▽△", f"score={int(s)}"))
            if f.get("anat_rs"):
                out.append((tk, d, "▽△", "💪"))
            if f.get("anat_rs_sec"):
                out.append((tk, d, "▽△", "🏆"))
        if f.get("anat_hl"):
            p = f.get("anat_hl_pct") or 0
            out.append((tk, d, "▽△", "HL💪🏆 " + ("+10%+" if p >= 10 else "<10%")))
        if f.get("anat_ll"):
            p = f.get("anat_ll_pct") or 0
            out.append((tk, d, "▽△", "LL💪🏆 " + ("−10%-" if p <= -10 else ">−10%")))
    return out


def anatomy():
    tks = sorted(pd.read_parquet(f"{DSRC}/anatomy_signals.parquet", columns=["ticker"]).ticker.unique())
    rows = []
    with Pool(6) as p:
        for o in p.imap_unordered(_anat, tks, chunksize=20):
            rows += o
    log("▽△ tokens", len(rows), "tickers", len(tks))
    return [pd.DataFrame(rows, columns=["ticker", "date", "row", "token"])]


def db_rows():
    c = duckdb.connect(); c.execute(f"ATTACH '{APPDB}' AS p (READ_ONLY)")
    B = "(select * from p.bars where universe <> 'index' and date >= DATE '2021-07-01' qualify row_number() over (partition by ticker, date order by universe) = 1)"
    if HIST:                                  # the 20-year DB has no score columns filled: they come from backfill_scores' parts
        c.execute(f"create temp table sc as select ticker, cast(date as varchar)[:10] d, any_value(buy_score) buy_score, any_value(ultra_score) ultra_score, "
                  f"any_value(ultra_score_v3) ultra_score_v3 from read_parquet('{DSRC}/score_hist_part*.parquet') group by 1, 2")
        B = (f"(select b.* exclude (buy_score, ultra_score, ultra_score_v3), s.buy_score, s.ultra_score, s.ultra_score_v3 from "
             f"(select * from p.bars where universe <> 'index' and date >= DATE '{FIRST}' qualify row_number() over (partition by ticker, date order by universe) = 1) b "
             f"left join sc s on s.ticker = b.ticker and s.d = cast(b.date as varchar)[:10])")
    if HIST:                                  # 2026-11-27: the 14-way union over the 20-year window+join CTE hung DuckDB for 8 h
        # (0 CPU, all threads waiting) — materialise the needed columns ONCE, spill to the research SSD
        c.execute("SET temp_directory='/Volumes/QUANT_RESEARCH/tmp_duckdb_hist'"); c.execute("SET memory_limit='8GB'")
        c.execute("SET preserve_insertion_order=false")
        c.execute(f"create temp table bb as select ticker, date, buy_score, ultra_score, ultra_score_v3, final_bull_score, beta_zone, "
                  f"prebreak_v2_band, prebreak_v3, rtb_phase, profile_score, profile_category, rsi_14, cci_20, w2_state, acc_exit_class from {B}")
        log("hist bars materialised", c.execute("select count(*) from bb").fetchone()[0])
        B = "bb"
    q = f"""select ticker, cast(date as varchar) date, rw as "row", token from (
      select ticker, date, 'BUY' rw, case when buy_score >= 80 then 'buy≥80' when buy_score >= 60 then 'buy60-79' when buy_score >= 40 then 'buy40-59' when buy_score is not null then 'buy<40' end token from {B}
      union all select ticker, date, 'UV3', case when ultra_score_v3 >= 30 then 'uv3≥30' when ultra_score_v3 >= 20 then 'uv3 20-29' when ultra_score_v3 >= 10 then 'uv3 10-19' when ultra_score_v3 is not null then 'uv3<10' end from {B}
      union all select ticker, date, 'SCORE', case when final_bull_score >= 70 then 'score≥70' when final_bull_score >= 50 then 'score50-69' when final_bull_score >= 30 then 'score30-49' when final_bull_score is not null then 'score<30' end from {B}
      union all select ticker, date, 'ULTRA', case when ultra_score >= 50 then 'ultra≥50' when ultra_score >= 30 then 'ultra30-49' when ultra_score >= 15 then 'ultra15-29' when ultra_score is not null then 'ultra<15' end from {B}
      union all select ticker, date, 'β', nullif(cast(beta_zone as varchar), '') from {B}
      union all select ticker, date, 'v2', nullif(cast(prebreak_v2_band as varchar), '') from {B}
      union all select ticker, date, 'V3', case when prebreak_v3 >= 40 then 'v3≥40' when prebreak_v3 >= 25 then 'v3 25-39' when prebreak_v3 >= 15 then 'v3 15-24' end from {B}
      union all select ticker, date, 'rtb', nullif(cast(rtb_phase as varchar), '') from {B}
      union all select ticker, date, 'Pf', case when profile_score >= 70 then 'pf≥70' when profile_score >= 50 then 'pf50-69' when profile_score >= 30 then 'pf30-49' end from {B}
      union all select ticker, date, 'Cat', nullif(cast(profile_category as varchar), '') from {B}
      union all select ticker, date, 'RSI', case when rsi_14 < 30 then 'rsi<30' when rsi_14 < 40 then 'rsi30-40' when rsi_14 > 70 then 'rsi>70' when rsi_14 > 60 then 'rsi60-70' end from {B}
      union all select ticker, date, 'CCI', case when cci_20 <= -200 then 'cci≤-200' when cci_20 <= -100 then 'cci-200..-100' when cci_20 >= 200 then 'cci≥200' when cci_20 >= 100 then 'cci100..200' end from {B}
      union all select ticker, date, 'W2', case when w2_state is not null then 'w2_state=' || w2_state end from {B}
      union all select ticker, date, 'ACC-exit', nullif(cast(acc_exit_class as varchar), '') from {B}
    ) where token is not null"""
    D = c.execute(q).fetchdf(); log("DB rows", len(D), D.row.value_counts().to_dict())
    return [D]


def evidence_w():
    E = pd.read_parquet(f"{ROOT}/data/evidence.parquet", columns=["ticker", "date", "ev_ax"])
    E["date"] = E.date.astype(str).str[:10]; E = E[E.date >= "2021-06-01"].copy()
    E["wk"] = pd.to_datetime(E.date).dt.strftime("%G-%V")
    E["ax"] = E.ev_ax.fillna("")
    g = E.groupby(["ticker", "wk"]).agg(date=("date", "max"), ax=("ax", lambda s: "".join(sorted(set("".join(s))))))
    g = g.reset_index(); g = g[g.date >= FIRST]
    n = g.ax.str.len()
    W = pd.DataFrame({"ticker": g.ticker, "date": g.date, "row": "⚖️W", "token": np.where(n >= 5, "evw5+", "evw" + n.astype(str))})
    log("⚖️W weeks", len(W)); return [W]


def vol15():
    c = duckdb.connect()
    V = c.execute(f"""select sym ticker, d date, o, m, c, crel from '{ROOT}/research_out/v15_turn20_v1/data/v15_norms.parquet'
                      where d >= '{FIRST}' and o is not null and m is not null and c is not null""").fetchdf()
    pk = np.maximum.reduce([V.o, V.m, V.c])
    toks = [("O≥3 lime", V.o >= 3.0), ("M>3.3 sky", V.m > 3.3), ("C>1.3× norm amber", V.crel > 1.3),
            ("peak<2.5", pk < 2.5), ("peak2.5-4", (pk >= 2.5) & (pk < 4)), ("peak4-6", (pk >= 4) & (pk < 6)), ("peak≥6", pk >= 6)]
    parts = [pd.DataFrame({"ticker": V.ticker[m], "date": V.date[m], "row": "💥15m", "token": t}) for t, m in toks]
    log("💥15m", sum(len(x) for x in parts)); return parts


def misc():
    c = duckdb.connect(); parts = []
    if HIST:                                  # only the V4 bins have a 20-year source
        V = c.execute(f"select ticker, date, v4_score_build s from '{DSRC}/v4_signals_hist.parquet' where date >= '{FIRST}'").fetchdf()
        b = pd.cut(V.s, [-1e9, -10, 0, 10, 25, 50, 1e9], labels=["<-10", "-10..0", "1-10", "11-25", "26-50", ">50"])
        parts.append(pd.DataFrame({"ticker": V.ticker, "date": V.date, "row": "V4", "token": "V4 " + b.astype(str)}))
        log("misc (hist: V4 bins)", sum(len(x) for x in parts)); return parts
    L = c.execute(f"""select ticker, cast(date as varchar) date, ls_pct, lsg_pct from '{ROOT}/data/layer_score_hist.parquet' where cast(date as varchar) >= '{FIRST}'""").fetchdf()
    for col, row in (("ls_pct", "🧩LS"), ("lsg_pct", "🧩LSG")):
        b = pd.cut(L[col], [-1, 10, 30, 70, 90, 101], labels=["≤10", "10-30", "30-70", "70-90", ">90"])
        m = b.notna(); parts.append(pd.DataFrame({"ticker": L.ticker[m], "date": L.date[m], "row": row, "token": row + " " + b[m].astype(str)}))
    V = c.execute(f"select ticker, date, v4_score_build s from '{ROOT}/data/v4_signals.parquet' where date >= '{FIRST}'").fetchdf()
    b = pd.cut(V.s, [-1e9, -10, 0, 10, 25, 50, 1e9], labels=["<-10", "-10..0", "1-10", "11-25", "26-50", ">50"])
    parts.append(pd.DataFrame({"ticker": V.ticker, "date": V.date, "row": "V4", "token": "V4 " + b.astype(str)}))
    T = c.execute(f"""select ticker, cast(date as varchar) date,
                        coalesce(len(string_split(nullif(tc_bull,''),' ')),0) + coalesce(len(string_split(nullif(tc_bull_w,''),' ')),0)
                      - coalesce(len(string_split(nullif(tc_bear,''),' ')),0) - coalesce(len(string_split(nullif(tc_bear_w,''),' ')),0) v5
                      from '{ROOT}/data/tc_signals.parquet' where cast(date as varchar) >= '{FIRST}'""").fetchdf()
    T = T[T.v5 != 0]; parts.append(pd.DataFrame({"ticker": T.ticker, "date": T.date, "row": "V5", "token": np.where(T.v5 >= 3, "V5≥+3", np.where(T.v5 > 0, "V5 +1..2", np.where(T.v5 <= -3, "V5≤-3", "V5 -1..-2")))}))
    A = c.execute(f"select ticker, date, event from '{ROOT}/data/acc_events_v1.parquet' where date >= '{FIRST}' and coalesce(event,'') <> ''").fetchdf()
    parts.append(pd.DataFrame({"ticker": A.ticker, "date": A.date, "row": "523", "token": "acc " + A.event}))
    log("misc", sum(len(x) for x in parts)); return parts


if __name__ == "__main__":
    import shutil
    # 2026-11-29: delete ONLY this script's own parts — the dir also holds rowsA_* (research_out/rows_a_hist), conf20 / vol_tf / turn_tf /
    # rank (build_extra_rows.py); the old rmtree of the whole dir would wipe them on every run (it now runs nightly, lake node N0.2)
    import glob as _g
    os.makedirs(PARTS, exist_ok=True)
    for _f in (_g.glob(f"{PARTS}/db_rows_*.parquet") + _g.glob(f"{PARTS}/evidence_w_*.parquet") + _g.glob(f"{PARTS}/vol15_*.parquet")
               + _g.glob(f"{PARTS}/misc_*.parquet") + _g.glob(f"{PARTS}/anatomy_*.parquet") + _g.glob(f"{PARTS}/stores_*.parquet")
               + _g.glob(f"{PARTS}/store_*.parquet")):
        os.remove(_f)
    for f in ((db_rows, misc, anatomy, stores) if HIST else (db_rows, evidence_w, vol15, misc, anatomy, stores)):
        for k, P in enumerate(f() or []):
            P.to_parquet(f"{PARTS}/{f.__name__}_{k:03d}.parquet", index=False)
    c = duckdb.connect()
    log("done", c.execute(f"select \"row\", count(*), count(distinct token) from '{PARTS}/*.parquet' group by 1 order by 1").fetchall())
